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

package clusteradmission

import (
	"bytes"
	"context"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestPendingExclusiveProgress(t *testing.T) {
	if os.Getenv("MO_TEST_ADMISSION_PROGRESS_CHILD") == "writer" {
		path := os.Getenv("MO_TEST_ADMISSION_PROGRESS_PATH")
		signals := os.Getenv("MO_TEST_ADMISSION_PROGRESS_SIGNALS")
		ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
		defer cancel()
		go func() {
			tick := time.NewTicker(5 * time.Millisecond)
			defer tick.Stop()
			for {
				select {
				case <-ctx.Done():
					return
				case <-tick.C:
					if _, err := os.Stat(filepath.Join(signals, "cancel")); err == nil {
						cancel()
						return
					}
				}
			}
		}()
		require.NoError(t, os.WriteFile(filepath.Join(signals, "started"), nil, 0o600))
		writer := newManagerWithSlots(path, time.Millisecond, 2)
		lease, err := writer.acquireRunnerExclusive(ctx)
		if errors.Is(err, context.Canceled) {
			return
		}
		require.NoError(t, err)
		require.NoError(t, os.WriteFile(filepath.Join(signals, "acquired"), nil, 0o600))
		require.Eventually(t, func() bool { _, err := os.Stat(filepath.Join(signals, "release")); return err == nil }, 10*time.Second, 5*time.Millisecond)
		require.NoError(t, lease.Release())
		return
	}
	for _, mode := range []string{"finish", "cancel", "crash"} {
		t.Run(mode, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "lock")
			signals := t.TempDir()
			holder := newManagerWithSlots(path, time.Millisecond, 2)
			owner, err := holder.acquire(context.Background())
			require.NoError(t, err)
			defer owner.Release()
			cmd := exec.CommandContext(t.Context(), os.Args[0], "-test.run=^TestPendingExclusiveProgress$", "-test.timeout=20s")
			cmd.Env = append(os.Environ(), "MO_TEST_ADMISSION_PROGRESS_CHILD=writer", "MO_TEST_ADMISSION_PROGRESS_PATH="+path, "MO_TEST_ADMISSION_PROGRESS_SIGNALS="+signals)
			output := &bytes.Buffer{}
			cmd.Stdout, cmd.Stderr = output, output
			require.NoError(t, cmd.Start())
			done := make(chan error, 1)
			go func() { done <- cmd.Wait() }()
			t.Cleanup(func() { _ = cmd.Process.Kill() })
			require.Eventually(t, func() bool { _, err := os.Stat(filepath.Join(signals, "started")); return err == nil }, 5*time.Second, 5*time.Millisecond)
			normal := newManagerWithSlots(path, time.Millisecond, 2)
			waitForPendingExclusive(t, normal)
			checkPendingBlocksFreeSlot(t, normal)
			if mode == "finish" {
				reentrant, err := holder.acquire(context.Background())
				require.NoError(t, err)
				require.NoError(t, owner.Release())
				require.Never(t, func() bool {
					_, err := os.Stat(filepath.Join(signals, "acquired"))
					return err == nil
				}, 50*time.Millisecond, 5*time.Millisecond)
				require.NoError(t, reentrant.Release())
				require.Eventually(t, func() bool { _, err := os.Stat(filepath.Join(signals, "acquired")); return err == nil }, 5*time.Second, 5*time.Millisecond)
				require.NoError(t, os.WriteFile(filepath.Join(signals, "release"), nil, 0o600))
				require.NoError(t, <-done, output.String())
			} else {
				if mode == "cancel" {
					require.NoError(t, os.WriteFile(filepath.Join(signals, "cancel"), nil, 0o600))
				} else {
					require.NoError(t, cmd.Process.Kill())
				}
				childErr := <-done
				if mode == "cancel" {
					require.NoError(t, childErr, output.String())
				} else {
					require.Error(t, childErr)
				}
			}
			ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
			defer cancel()
			lease, err := normal.acquire(ctx)
			require.NoError(t, err)
			require.NoError(t, lease.Release())
		})
	}
}

func TestPendingExclusiveAcrossManagers(t *testing.T) {
	path := filepath.Join(t.TempDir(), "lock")
	owner := newManagerWithSlots(path, time.Millisecond, 2)
	first, err := owner.acquire(context.Background())
	require.NoError(t, err)
	defer first.Release()
	writer := newManagerWithSlots(path, time.Millisecond, 2)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	type result struct {
		lease *Lease
		err   error
	}
	done := make(chan result, 1)
	go func() { lease, err := writer.acquireRunnerExclusive(ctx); done <- result{lease, err} }()
	later := newManagerWithSlots(path, time.Millisecond, 2)
	waitForPendingExclusive(t, later)
	checkPendingBlocksFreeSlot(t, later)

	// A second waiter must be cancellable without releasing the first
	// waiter's process-wide intent.
	second := newManagerWithSlots(path, time.Millisecond, 2)
	checkAdmissionWaitAndCancel(t, second.acquireRunnerExclusive)
	runAdmissionHelperWithSlots(t, path, "blocked", 2)
	require.NoError(t, first.Release())
	result1 := <-done
	require.NoError(t, result1.err)
	require.NoError(t, result1.lease.Release())
	runAdmissionHelperWithSlots(t, path, "acquired", 2)
}

func waitForPendingExclusive(t *testing.T, manager *manager) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		pending, err := manager.exclusiveIntentPending()
		require.NoError(t, err)
		if pending {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatal("exclusive waiter never registered its intent")
}

// The first Done call checks the manager mutex; the next signals that an
// acquisition has reached its external admission wait.
type admissionWaitContext struct {
	context.Context
	doneCalls int
	waiting   chan struct{}
}

func (c *admissionWaitContext) Done() <-chan struct{} {
	c.doneCalls++
	if c.doneCalls == 2 {
		close(c.waiting)
	}
	return c.Context.Done()
}

// A free slot is available throughout this probe. A registered exclusive
// request must prevent a later ordinary acquisition from taking it.
func checkPendingBlocksFreeSlot(t *testing.T, manager *manager) {
	t.Helper()
	checkAdmissionWaitAndCancel(t, manager.acquire)
}

// Observe the file-lock wait before canceling; a deadline alone can expire
// before the contender has attempted admission.
func checkAdmissionWaitAndCancel(t *testing.T, acquire func(context.Context) (*Lease, error)) {
	t.Helper()
	base, cancel := context.WithCancel(t.Context())
	defer cancel()
	ctx := &admissionWaitContext{Context: base, waiting: make(chan struct{})}
	result := make(chan acquisitionResult, 1)
	go func() {
		lease, err := acquire(ctx)
		result <- acquisitionResult{lease, err}
	}()
	select {
	case <-ctx.waiting:
	case acquired := <-result:
		if acquired.lease != nil {
			require.NoError(t, acquired.lease.Release())
		}
		t.Fatalf("admission returned before waiting: %v", acquired.err)
	case <-time.After(5 * time.Second):
		t.Fatal("admission did not reach its external wait")
	}
	cancel()
	select {
	case acquired := <-result:
		if acquired.lease != nil {
			require.NoError(t, acquired.lease.Release())
		}
		require.ErrorIs(t, acquired.err, context.Canceled)
	case <-time.After(5 * time.Second):
		t.Fatal("admission did not stop after cancellation")
	}
}

func TestAdmissionIntentFailure(t *testing.T) {
	for _, exclusive := range []bool{false, true} {
		t.Run(map[bool]string{false: "slot", true: "exclusive"}[exclusive], func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "cluster.lock")
			require.NoError(t, os.Mkdir(path+".intent", 0o700))
			manager := newManagerWithSlots(path, time.Millisecond, 2)
			acquire := manager.acquire
			if exclusive {
				acquire = manager.acquireRunnerExclusive
			}
			lease, err := acquire(t.Context())
			require.Error(t, err)
			require.Nil(t, lease)
			require.NoError(t, os.Remove(path+".intent"))
			lease, err = acquire(t.Context())
			require.NoError(t, err)
			require.NoError(t, lease.Release())
		})
	}
}
