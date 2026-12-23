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
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/gofrs/flock"
	"github.com/stretchr/testify/require"
)

const (
	helperModeEnv    = "MO_CLUSTER_ADMISSION_HELPER_MODE"
	helperPathEnv    = "MO_CLUSTER_ADMISSION_HELPER_PATH"
	helperSlotsEnv   = "MO_CLUSTER_ADMISSION_HELPER_SLOTS"
	helperReadyEnv   = "MO_CLUSTER_ADMISSION_HELPER_READY"
	helperReleaseEnv = "MO_CLUSTER_ADMISSION_HELPER_RELEASE"
)

func TestAdmissionSlotsFromEnv(t *testing.T) {
	t.Setenv(admissionSlotsEnv, "")
	require.Equal(t, 1, admissionSlotsFromEnv())
	t.Setenv(admissionSlotsEnv, "2")
	require.Equal(t, 2, admissionSlotsFromEnv())
	for _, value := range []string{"0", "-1", "5", "bad"} {
		t.Run(value, func(t *testing.T) {
			t.Setenv(admissionSlotsEnv, value)
			require.Panics(t, func() { admissionSlotsFromEnv() })
		})
	}
}

func TestAdmissionIsReentrantWithinProcessAndExclusiveAcrossManagers(t *testing.T) {
	path := filepath.Join(t.TempDir(), "cluster.lock")
	owner := newManager(path, time.Millisecond)
	contender := newManager(path, time.Millisecond)

	first, err := owner.acquire(context.Background())
	require.NoError(t, err)
	second, err := owner.acquire(context.Background())
	require.NoError(t, err)

	tryContender := func() {
		ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
		defer cancel()
		_, err := contender.acquire(ctx)
		require.ErrorIs(t, err, context.DeadlineExceeded)
	}
	tryContender()
	require.NoError(t, first.Release())
	tryContender()
	require.NoError(t, second.Release())

	next, err := contender.acquire(context.Background())
	require.NoError(t, err)
	require.NoError(t, next.Release())
	require.NoError(t, next.Release())
}

func TestAdmissionTwoSlotsAllowTwoManagers(t *testing.T) {
	path := filepath.Join(t.TempDir(), "cluster.lock")
	firstOwner := newManagerWithSlots(path, time.Millisecond, 2)
	secondOwner := newManagerWithSlots(path, time.Millisecond, 2)
	thirdOwner := newManagerWithSlots(path, time.Millisecond, 2)

	first, err := firstOwner.acquire(context.Background())
	require.NoError(t, err)
	second, err := secondOwner.acquire(context.Background())
	require.NoError(t, err)
	reentrant, err := firstOwner.acquire(context.Background())
	require.NoError(t, err)

	tryThird := func() {
		ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
		defer cancel()
		_, err := thirdOwner.acquire(ctx)
		require.ErrorIs(t, err, context.DeadlineExceeded)
	}
	tryThird()
	require.NoError(t, first.Release())
	tryThird()
	require.NoError(t, reentrant.Release())

	third, err := thirdOwner.acquire(context.Background())
	require.NoError(t, err)
	require.NoError(t, second.Release())
	require.NoError(t, third.Release())
}

func TestAcquireRetriesFailedFinalCleanupBeforeReentrant(t *testing.T) {
	path := filepath.Join(t.TempDir(), "cluster.lock")
	manager := newManagerWithSlots(path, time.Millisecond, 2)
	lease, err := manager.acquire(context.Background())
	require.NoError(t, err)

	calls := 0
	manager.closeFn = func(lock *flock.Flock) error {
		calls++
		if calls == 2 || calls == 3 {
			return errors.New("injected final cleanup failure")
		}
		return lock.Close()
	}
	// The slot close succeeds, but the shared guard close fails. Reentrant
	// acquisition must not turn that failed cleanup into a new admission.
	require.Error(t, lease.Release())
	require.True(t, manager.cleanupPending)
	_, err = manager.acquire(context.Background())
	require.Error(t, err)
	require.True(t, manager.cleanupPending)
	require.Equal(t, 1, manager.references)

	manager.closeFn = func(lock *flock.Flock) error { return lock.Close() }
	next, err := manager.acquire(context.Background())
	require.NoError(t, err)
	require.NotNil(t, manager.lock)
	require.False(t, manager.cleanupPending)

	// Retrying the old lease after recovery must not release the new lease.
	require.NoError(t, lease.Release())
	require.Equal(t, 1, manager.references)
	require.NotNil(t, manager.lock)
	require.NoError(t, next.Release())
}

func TestAcquireRejectsInvalidContexts(t *testing.T) {
	manager := newManager(filepath.Join(t.TempDir(), "cluster.lock"), time.Millisecond)

	_, err := manager.acquire(nil)
	require.ErrorContains(t, err, "requires a context")

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	_, err = manager.acquire(ctx)
	require.True(t, errors.Is(err, context.Canceled))
}

func TestAdmissionIsExclusiveAcrossProcesses(t *testing.T) {
	path := filepath.Join(t.TempDir(), "cluster.lock")
	owner := newManager(path, time.Millisecond)
	lease, err := owner.acquire(context.Background())
	require.NoError(t, err)

	runAdmissionHelper(t, path, "blocked")
	require.NoError(t, lease.Release())
	runAdmissionHelper(t, path, "acquired")
}

func TestAcquireExclusiveIsReentrantAndBlocksSlotManagers(t *testing.T) {
	previous := processAdmission
	path := filepath.Join(t.TempDir(), "cluster.lock")
	processAdmission = newManagerWithSlots(path, time.Millisecond, 2)
	t.Cleanup(func() { processAdmission = previous })

	first, err := AcquireExclusive(context.Background())
	require.NoError(t, err)
	second, err := AcquireExclusive(context.Background())
	require.NoError(t, err)
	third, err := AcquireExclusive(context.Background())
	require.NoError(t, err)

	contender := newManagerWithSlots(path, time.Millisecond, 2)
	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()
	_, err = contender.acquire(ctx)
	require.ErrorIs(t, err, context.DeadlineExceeded)
	require.NoError(t, first.Release())
	require.NoError(t, second.Release())
	require.NoError(t, third.Release())

	lease, err := contender.acquire(context.Background())
	require.NoError(t, err)
	require.NoError(t, lease.Release())
}

func TestAcquireExclusiveAcrossProcesses(t *testing.T) {
	previous := processAdmission
	path := filepath.Join(t.TempDir(), "cluster.lock")
	processAdmission = newManagerWithSlots(path, time.Millisecond, 2)
	t.Cleanup(func() { processAdmission = previous })

	exclusive, err := AcquireExclusive(context.Background())
	require.NoError(t, err)
	runAdmissionHelperWithSlots(t, path, "blocked", 2)
	require.NoError(t, exclusive.Release())

	slot, err := Acquire(context.Background())
	require.NoError(t, err)
	runAdmissionHelperWithSlots(t, path, "exclusive-blocked", 2)
	require.NoError(t, slot.Release())
	runAdmissionHelperWithSlots(t, path, "exclusive-acquired", 2)
}

func TestMixedFixtureKindsRejectedWithinProcess(t *testing.T) {
	for _, slots := range []int{1, 2} {
		t.Run(strconv.Itoa(slots), func(t *testing.T) {
			previous := processAdmission
			path := filepath.Join(t.TempDir(), "cluster.lock")
			processAdmission = newManagerWithSlots(path, time.Millisecond, slots)
			t.Cleanup(func() { processAdmission = previous })

			slot, err := Acquire(context.Background())
			require.NoError(t, err)
			_, err = AcquireExclusive(context.Background())
			require.ErrorContains(t, err, "cannot mix slot-based and exclusive test fixtures")
			require.NoError(t, slot.Release())

			exclusive, err := AcquireExclusive(context.Background())
			require.NoError(t, err)
			_, err = Acquire(context.Background())
			require.ErrorContains(t, err, "cannot mix slot-based and exclusive test fixtures")
			require.NoError(t, exclusive.Release())

			next, err := Acquire(context.Background())
			require.NoError(t, err)
			require.NoError(t, next.Release())
		})
	}
}

func TestAcquireExclusiveRetriesRelease(t *testing.T) {
	previous := processAdmission
	path := filepath.Join(t.TempDir(), "cluster.lock")
	processAdmission = newManager(path, time.Millisecond)
	t.Cleanup(func() { processAdmission = previous })

	lease, err := AcquireExclusive(context.Background())
	require.NoError(t, err)
	injected := errors.New("injected exclusive close failure")
	closeFn := processAdmission.closeFn
	processAdmission.closeFn = func(*flock.Flock) error { return injected }
	require.ErrorIs(t, lease.Release(), injected)
	require.False(t, lease.released)

	processAdmission.closeFn = closeFn
	require.NoError(t, lease.Release())
	require.True(t, lease.released)
	next, err := AcquireExclusive(context.Background())
	require.NoError(t, err)
	require.NoError(t, next.Release())
}

func TestAdmissionTwoSlotsAcrossProcesses(t *testing.T) {
	path := filepath.Join(t.TempDir(), "cluster.lock")
	owner := newManagerWithSlots(path, time.Millisecond, 2)
	lease, err := owner.acquire(context.Background())
	require.NoError(t, err)
	startAdmissionHolder(t, path, 2)

	// The parent and helper each own one slot, so a third process must wait.
	runAdmissionHelperWithSlots(t, path, "blocked", 2)
	require.NoError(t, lease.Release())
	runAdmissionHelperWithSlots(t, path, "acquired", 2)
}

func TestExclusiveAdmissionBlocksMultiSlotManagers(t *testing.T) {
	path := filepath.Join(t.TempDir(), "cluster.lock")
	exclusive := newManager(path, time.Millisecond)
	multi := newManagerWithSlots(path, time.Millisecond, 2)

	lease, err := exclusive.acquire(context.Background())
	require.NoError(t, err)
	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	_, err = multi.acquire(ctx)
	cancel()
	require.ErrorIs(t, err, context.DeadlineExceeded)
	require.NoError(t, lease.Release())

	multiLease, err := multi.acquire(context.Background())
	require.NoError(t, err)
	ctx, cancel = context.WithTimeout(context.Background(), 100*time.Millisecond)
	_, err = exclusive.acquire(ctx)
	cancel()
	require.ErrorIs(t, err, context.DeadlineExceeded)
	require.NoError(t, multiLease.Release())

	exclusiveAgain, err := exclusive.acquire(context.Background())
	require.NoError(t, err)
	require.NoError(t, exclusiveAgain.Release())
}

func TestExclusiveAdmissionBlocksMultiSlotProcess(t *testing.T) {
	path := filepath.Join(t.TempDir(), "cluster.lock")
	exclusive := newManager(path, time.Millisecond)
	lease, err := exclusive.acquire(context.Background())
	require.NoError(t, err)
	runAdmissionHelperWithSlots(t, path, "blocked", 2)
	require.NoError(t, lease.Release())
	runAdmissionHelperWithSlots(t, path, "acquired", 2)

	multi := newManagerWithSlots(path, time.Millisecond, 2)
	multiLease, err := multi.acquire(context.Background())
	require.NoError(t, err)
	runAdmissionHelper(t, path, "blocked")
	require.NoError(t, multiLease.Release())
	runAdmissionHelper(t, path, "acquired")
}

func TestAdmissionSubprocessHelper(t *testing.T) {
	mode := os.Getenv(helperModeEnv)
	if mode == "" {
		return
	}
	slots := 1
	if value := os.Getenv(helperSlotsEnv); value != "" {
		parsed, err := strconv.Atoi(value)
		require.NoError(t, err)
		slots = parsed
	}
	var acquire func(context.Context) (*Lease, error)
	if mode == "exclusive-blocked" || mode == "exclusive-acquired" {
		path := os.Getenv(helperPathEnv)
		processAdmission = newManagerWithSlots(path, time.Millisecond, slots)
		acquire = AcquireExclusive
	} else {
		manager := newManagerWithSlots(os.Getenv(helperPathEnv), time.Millisecond, slots)
		acquire = manager.acquire
	}
	if mode == "blocked" || mode == "exclusive-blocked" {
		checkAdmissionWaitAndCancel(t, acquire)
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	lease, err := acquire(ctx)

	switch mode {
	case "acquired", "exclusive-acquired":
		require.NoError(t, err)
		require.NoError(t, lease.Release())
	case "hold":
		require.NoError(t, err)
		readyPath := os.Getenv(helperReadyEnv)
		require.NotEmpty(t, readyPath)
		require.NoError(t, os.WriteFile(readyPath, []byte("ready"), 0o600))
		releasePath := os.Getenv(helperReleaseEnv)
		require.NotEmpty(t, releasePath)
		require.Eventually(t, func() bool {
			_, err := os.Stat(releasePath)
			return err == nil
		}, 30*time.Second, 5*time.Millisecond)
		require.NoError(t, lease.Release())
	default:
		t.Fatalf("unknown helper mode %q", mode)
	}
}

func runAdmissionHelper(t *testing.T, path, mode string) {
	t.Helper()
	runAdmissionHelperWithSlots(t, path, mode, 1)
}

func runAdmissionHelperWithSlots(t *testing.T, path, mode string, slots int) {
	t.Helper()
	cmd := exec.Command(os.Args[0], "-test.run=^TestAdmissionSubprocessHelper$")
	cmd.Env = append(os.Environ(),
		helperModeEnv+"="+mode,
		helperPathEnv+"="+path,
		helperSlotsEnv+"="+strconv.Itoa(slots),
	)
	output, err := cmd.CombinedOutput()
	require.NoError(t, err, string(output))
}

func startAdmissionHolder(t *testing.T, path string, slots int) {
	t.Helper()
	dir := t.TempDir()
	readyPath := filepath.Join(dir, "ready")
	releasePath := filepath.Join(dir, "release")
	cmd := exec.Command(os.Args[0], "-test.run=^TestAdmissionSubprocessHelper$")
	cmd.Env = append(os.Environ(),
		helperModeEnv+"=hold",
		helperPathEnv+"="+path,
		helperSlotsEnv+"="+strconv.Itoa(slots),
		helperReadyEnv+"="+readyPath,
		helperReleaseEnv+"="+releasePath,
	)
	var output bytes.Buffer
	cmd.Stdout = &output
	cmd.Stderr = &output
	require.NoError(t, cmd.Start())

	var once sync.Once
	stop := func() {
		once.Do(func() {
			_ = os.WriteFile(releasePath, []byte("release"), 0o600)
			done := make(chan error, 1)
			go func() { done <- cmd.Wait() }()
			select {
			case err := <-done:
				require.NoError(t, err, output.String())
			case <-time.After(15 * time.Second):
				require.NoError(t, cmd.Process.Kill())
				<-done
				t.Fatalf("admission helper did not stop: %s", output.String())
			}
		})
	}
	t.Cleanup(stop)
	require.Eventually(t, func() bool {
		_, err := os.Stat(readyPath)
		return err == nil
	}, 15*time.Second, 5*time.Millisecond, "admission helper did not become ready")
}

func TestCoverageAdmissionEvents(t *testing.T) {
	for _, slots := range []int{1, 2} {
		t.Run(strconv.Itoa(slots), func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "cluster.lock")
			owner := newManagerWithSlots(path, time.Millisecond, slots)
			other := newManagerWithSlots(path, time.Millisecond, slots)
			var events []string
			owner.report = func(event string) { events = append(events, event) }
			first, err := owner.acquire(context.Background())
			require.NoError(t, err)
			defer first.Release()
			second, err := owner.acquire(context.Background())
			require.NoError(t, err)
			defer second.Release()
			require.NoError(t, first.Release())
			require.Equal(t, []string{"held"}, events)

			// Cancel on the first contention event instead of relying on a timer.
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			other.report = func(event string) {
				events = append(events, event)
				if event == "waiting" {
					cancel()
				}
			}
			_, err = other.acquireRunnerExclusive(ctx)
			require.ErrorIs(t, err, context.Canceled)
			require.NoError(t, second.Release())
			require.Equal(t, []string{"held", "waiting", "idle", "idle"}, events)

			blocker, err := owner.acquireRunnerExclusive(context.Background())
			require.NoError(t, err)
			defer blocker.Release()
			other.report = func(event string) {
				events = append(events, event)
				if event == "waiting" {
					require.NoError(t, blocker.Release())
				}
			}
			ctx, stop := context.WithTimeout(context.Background(), 5*time.Second)
			defer stop()
			next, err := other.acquire(ctx)
			require.NoError(t, err)
			require.NoError(t, next.Release())
			require.Equal(t, []string{"held", "waiting", "idle", "held", "idle"}, events[4:])
		})
	}
}

func TestCoverageAdmissionRecordBoundaries(t *testing.T) {
	const probe = "MO_ADMISSION_RECORD_PROBE"
	if os.Getenv(probe) == "1" {
		_, err := os.Stdout.WriteString("progress...")
		require.NoError(t, err)
		lease, err := Acquire(t.Context())
		require.NoError(t, err)
		_, err = os.Stdout.WriteString("closing...")
		require.NoError(t, err)
		require.NoError(t, lease.Release())
		return
	}
	cmd := exec.CommandContext(t.Context(), os.Args[0], "-test.run=^TestCoverageAdmissionRecordBoundaries$", "-test.timeout=15s")
	cmd.Env = append(os.Environ(), probe+"=1", "MO_COVERAGE_ADMISSION_EVENTS=1", "TMPDIR="+t.TempDir())
	out, err := cmd.CombinedOutput()
	require.NoError(t, err, string(out))
	require.Contains(t, string(out), "progress...\nMO_CLUSTER_ADMISSION held\nclosing...\nMO_CLUSTER_ADMISSION idle\n")
}
