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
	"bufio"
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/matrixorigin/matrixone/pkg/common/refs"
)

const (
	helperModeEnv = "MO_CLUSTER_ADMISSION_HELPER_MODE"
	helperPathEnv = "MO_CLUSTER_ADMISSION_HELPER_PATH"
)

func TestAdmissionRejectsImplicitReentrancyAndAllowsExplicitConcurrency(t *testing.T) {
	t.Setenv(ProcessPoolSizeEnv, "2")
	for _, initial := range []struct {
		name string
		mode Mode
	}{
		{"exclusive", Exclusive},
		{"pooled", AllowConcurrentProcesses},
	} {
		t.Run(initial.name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "cluster.lock")
			owner := NewManager(path, time.Millisecond)
			contender := NewManager(path, time.Millisecond)
			first, err := owner.Acquire(t.Context(), initial.mode)
			require.NoError(t, err)
			t.Cleanup(func() { require.NoError(t, first.Release()) })
			for _, next := range []struct {
				name   string
				mode   Mode
				borrow bool
			}{
				{"exclusive", Exclusive, false},
				{"local", AllowConcurrent, true},
				{"process", AllowConcurrentProcesses, false},
				{"local-and-process", AllowConcurrent | AllowConcurrentProcesses, true},
			} {
				t.Run(next.name, func(t *testing.T) {
					lease, err := owner.Acquire(t.Context(), next.mode)
					if !next.borrow {
						require.ErrorContains(t, err, "another complete test cluster")
						require.Nil(t, lease)
						require.Equal(t, refs.LockedCount(1), owner.references)
						return
					}
					require.NoError(t, err)
					t.Cleanup(func() { require.NoError(t, lease.Release()) })
					require.NoError(t, lease.Release())
					require.Equal(t, refs.LockedCount(1), owner.references)
				})
			}
			canceled, cancel := context.WithCancel(t.Context())
			cancel()
			_, err = owner.Acquire(canceled, AllowConcurrent|AllowConcurrentProcesses)
			require.ErrorIs(t, err, context.Canceled)
			require.Equal(t, refs.LockedCount(1), owner.references)
			second, err := owner.Acquire(t.Context(), AllowConcurrent)
			require.NoError(t, err)
			t.Cleanup(func() { require.NoError(t, second.Release()) })
			tryContender := func() {
				ctx, cancel := context.WithTimeout(t.Context(), 100*time.Millisecond)
				defer cancel()
				lease, err := contender.Acquire(ctx, Exclusive)
				require.ErrorIs(t, err, context.DeadlineExceeded)
				require.Nil(t, lease)
			}
			tryContender()
			require.NoError(t, first.Release())
			tryContender()
			require.NoError(t, second.Release())
			next, err := contender.Acquire(t.Context(), Exclusive)
			require.NoError(t, err)
			t.Cleanup(func() { require.NoError(t, next.Release()) })
			require.NoError(t, next.Release())
			require.NoError(t, next.Release())
		})
	}
}

func TestAcquireRejectsInvalidContexts(t *testing.T) {
	manager := NewManager(filepath.Join(t.TempDir(), "cluster.lock"), time.Millisecond)

	_, err := manager.Acquire(nil, Exclusive)
	require.ErrorContains(t, err, "requires a context")

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	_, err = manager.Acquire(ctx, Exclusive)
	require.True(t, errors.Is(err, context.Canceled))
}

func TestAdmissionLeaseReportsTiming(t *testing.T) {
	manager := NewManager(filepath.Join(t.TempDir(), "cluster.lock"), time.Millisecond)
	lease, err := manager.Acquire(context.Background(), Exclusive)
	require.NoError(t, err)

	beforeRelease := lease.Timing()
	require.False(t, beforeRelease.RequestedAt.IsZero())
	require.False(t, beforeRelease.AcquiredAt.IsZero())
	require.GreaterOrEqual(t, beforeRelease.WaitDuration, time.Duration(0))
	require.GreaterOrEqual(t, beforeRelease.HoldDuration, time.Duration(0))
	require.True(t, beforeRelease.ReleasedAt.IsZero())

	require.NoError(t, lease.Release())
	afterRelease := lease.Timing()
	require.False(t, afterRelease.ReleasedAt.IsZero())
	require.GreaterOrEqual(t, afterRelease.WaitDuration, time.Duration(0))
	require.GreaterOrEqual(t, afterRelease.HoldDuration, beforeRelease.HoldDuration)
}

func TestAdmissionIsExclusiveAcrossProcesses(t *testing.T) {
	path := filepath.Join(t.TempDir(), "cluster.lock")
	owner := NewManager(path, time.Millisecond)
	lease, err := owner.Acquire(context.Background(), Exclusive)
	require.NoError(t, err)

	runAdmissionHelper(t, path, "blocked")
	require.NoError(t, lease.Release())
	runAdmissionHelper(t, path, "acquired")
}

func TestAdmissionProcessPoolIsBoundedAndExcludesExclusive(t *testing.T) {
	t.Setenv(ProcessPoolSizeEnv, "2")
	path := filepath.Join(t.TempDir(), "cluster.lock")
	firstManager := NewManager(path, time.Millisecond)
	secondManager := NewManager(path, time.Millisecond)
	thirdManager := NewManager(path, time.Millisecond)

	first, err := firstManager.Acquire(context.Background(), AllowConcurrent|AllowConcurrentProcesses)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, first.Release()) })
	second, err := secondManager.Acquire(context.Background(), AllowConcurrentProcesses)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, second.Release()) })

	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()
	_, err = thirdManager.Acquire(ctx, AllowConcurrentProcesses)
	require.ErrorIs(t, err, context.DeadlineExceeded)

	exclusiveManager := NewManager(path, time.Millisecond)
	exclusiveCtx, exclusiveCancel := context.WithTimeout(t.Context(), 20*time.Millisecond)
	defer exclusiveCancel()
	_, err = exclusiveManager.Acquire(exclusiveCtx, Exclusive)
	require.ErrorIs(t, err, context.DeadlineExceeded)

	borrowed, err := firstManager.Acquire(t.Context(), AllowConcurrent|AllowConcurrentProcesses)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, borrowed.Release()) })
	require.NoError(t, first.Release())
	retainedCtx, retainedCancel := context.WithTimeout(t.Context(), 20*time.Millisecond)
	defer retainedCancel()
	_, err = thirdManager.Acquire(retainedCtx, AllowConcurrentProcesses)
	require.ErrorIs(t, err, context.DeadlineExceeded, "borrower retains the first process slot")
	require.NoError(t, borrowed.Release())
	next, err := thirdManager.Acquire(context.Background(), AllowConcurrentProcesses)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, next.Release()) })
	require.NoError(t, next.Release())
	require.NoError(t, second.Release())
}

func TestAdmissionProcessPoolWorksAcrossProcesses(t *testing.T) {
	t.Setenv(ProcessPoolSizeEnv, "2")
	path := filepath.Join(t.TempDir(), "cluster.lock")
	owner := NewManager(path, time.Millisecond)
	lease, err := owner.Acquire(context.Background(), AllowConcurrentProcesses)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, lease.Release()) })

	// The subprocess must take the second slot rather than wait for the
	// owner's shared gate. This exercises the same file-lock boundary used by
	// two concurrent race-UT batch processes.
	runAdmissionHelper(t, path, "pooled-acquired")
}

func TestAdmissionSubprocessHelper(t *testing.T) {
	mode := os.Getenv(helperModeEnv)
	if mode == "" {
		return
	}
	manager := NewManager(os.Getenv(helperPathEnv), time.Millisecond)
	// Only the negative probe expects the acquisition deadline to expire.
	timeout := 5 * time.Second
	if mode == "blocked" {
		timeout = 100 * time.Millisecond
	}
	ctx, cancel := context.WithTimeout(t.Context(), timeout)
	defer cancel()
	modeValue := Exclusive
	if mode == "pooled-acquired" {
		modeValue = AllowConcurrentProcesses
	}
	lease, err := manager.Acquire(ctx, modeValue)

	switch mode {
	case "blocked":
		require.ErrorIs(t, err, context.DeadlineExceeded)
	case "hold":
		require.NoError(t, err)
		fmt.Println("ready")
		var buffer [1]byte
		_, _ = os.Stdin.Read(buffer[:])
		require.NoError(t, lease.Release())
	case "acquired", "pooled-acquired":
		require.NoError(t, err)
		require.NoError(t, lease.Release())
	default:
		t.Fatalf("unknown helper mode %q", mode)
	}
}

func runAdmissionHelper(t *testing.T, path, mode string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestAdmissionSubprocessHelper$")
	cmd.Env = append(os.Environ(),
		helperModeEnv+"="+mode,
		helperPathEnv+"="+path,
	)
	output, err := cmd.CombinedOutput()
	require.NoErrorf(t, err, "admission helper %s: %s", mode, output)
}

// The test binary may print a failure header before the acquisition error.
// Keep reading until readiness, exit or the pipe deadline, retaining bounded diagnostics.
func waitForAdmissionReady(r io.Reader) error {
	var output bytes.Buffer
	reader := bufio.NewReader(io.TeeReader(io.LimitReader(r, 64<<10), &output))
	for {
		line, err := reader.ReadString('\n')
		if err != nil {
			return fmt.Errorf("admission helper did not signal readiness: %w\n%s", err, output.String())
		}
		if line == "ready\n" {
			return nil
		}
	}
}

func TestAdmissionReadinessDiagnostics(t *testing.T) {
	output := "--- FAIL: TestAdmissionSubprocessHelper\n    acquire: context deadline exceeded\n"
	err := waitForAdmissionReady(bytes.NewBufferString(output))
	require.ErrorIs(t, err, io.EOF)
	require.ErrorContains(t, err, output)
	require.Error(t, waitForAdmissionReady(bytes.NewBufferString("not ready\n")))
}

func TestProcessDeathReleasesAdmission(t *testing.T) {
	path := filepath.Join(t.TempDir(), "cluster.lock")
	readyRead, readyWrite, err := os.Pipe()
	require.NoError(t, err)
	defer readyRead.Close()
	defer readyWrite.Close()
	inputRead, inputWrite, err := os.Pipe()
	require.NoError(t, err)
	defer inputRead.Close()
	defer inputWrite.Close()
	cmd := exec.Command(os.Args[0], "-test.run=^TestAdmissionSubprocessHelper$")
	cmd.Env = append(os.Environ(), helperModeEnv+"=hold", helperPathEnv+"="+path)
	cmd.Stdin, cmd.Stdout, cmd.Stderr = inputRead, readyWrite, readyWrite
	require.NoError(t, cmd.Start())
	var stopped sync.Once
	stop := func() { stopped.Do(func() { _ = cmd.Process.Kill(); _ = cmd.Wait() }) }
	t.Cleanup(stop)
	require.NoError(t, readyWrite.Close())
	// Allow time for process startup and failure reporting around Acquire.
	require.NoError(t, readyRead.SetReadDeadline(time.Now().Add(10*time.Second)))
	require.NoError(t, waitForAdmissionReady(readyRead))
	runAdmissionHelper(t, path, "blocked")
	stop()
	runAdmissionHelper(t, path, "acquired")
}

func TestAdmissionProcessPoolEnvironment(t *testing.T) {
	for _, value := range []string{"", "0", "1", "invalid", "2"} {
		t.Run(value, func(t *testing.T) {
			t.Setenv(ProcessPoolSizeEnv, value)
			path := filepath.Join(t.TempDir(), "cluster.lock")
			m := NewManager(path, time.Millisecond)
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			if value != "2" {
				// Invalid configuration must be reported even while another
				// cluster owns the namespace, rather than waiting for capacity.
				owner, err := NewManager(path, time.Millisecond).Acquire(ctx, Exclusive)
				require.NoError(t, err)
				t.Cleanup(func() { require.NoError(t, owner.Release()) })
			}
			lease, err := m.Acquire(ctx, AllowConcurrentProcesses)
			if value != "2" {
				require.ErrorContains(t, err, ProcessPoolSizeEnv)
				require.Nil(t, lease)
				return
			}
			require.NoError(t, err)
			t.Cleanup(func() { require.NoError(t, lease.Release()) })
			require.NoError(t, lease.Release())
			// An ordinary exclusive lease must work again after the pool releases.
			next, err := m.Acquire(t.Context(), Exclusive)
			require.NoError(t, err)
			t.Cleanup(func() { require.NoError(t, next.Release()) })
		})
	}
}

func TestAdmissionProcessPoolBlockedByExclusive(t *testing.T) {
	t.Setenv(ProcessPoolSizeEnv, "2")
	path := filepath.Join(t.TempDir(), "cluster.lock")
	owner := NewManager(path, time.Millisecond)
	lease, err := owner.Acquire(t.Context(), Exclusive)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, lease.Release()) })
	contender := NewManager(path, time.Millisecond)
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Millisecond)
	defer cancel()
	_, err = contender.Acquire(ctx, AllowConcurrentProcesses)
	require.ErrorIs(t, err, context.DeadlineExceeded)
	require.Nil(t, contender.lock)
	require.Nil(t, contender.gate)
	require.NoError(t, lease.Release())
	next, err := contender.Acquire(t.Context(), AllowConcurrentProcesses)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, next.Release()) })
}

// admissionWaitContext exposes the first retry wait, after an unsuccessful
// lock attempt. It lets tests order contenders without scheduling sleeps.
type admissionWaitContext struct {
	context.Context
	waiting chan struct{}
	once    sync.Once
}

func (c *admissionWaitContext) Done() <-chan struct{} {
	c.once.Do(func() { close(c.waiting) })
	return c.Context.Done()
}

func TestWaitingExclusiveAdmissionStopsNewPoolMembers(t *testing.T) {
	t.Setenv(ProcessPoolSizeEnv, "2")
	for _, cancelExclusive := range []bool{false, true} {
		t.Run(fmt.Sprintf("cancel=%v", cancelExclusive), func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
			defer cancel()
			path := filepath.Join(t.TempDir(), "cluster.lock")
			first, err := NewManager(path, time.Millisecond).Acquire(ctx, AllowConcurrentProcesses)
			require.NoError(t, err)
			t.Cleanup(func() { require.NoError(t, first.Release()) })

			type acquisition struct {
				waiting chan struct{}
				done    chan struct{}
				cancel  context.CancelFunc
				lease   *Lease
				err     error
			}
			start := func(mode Mode) *acquisition {
				child, stop := context.WithCancel(ctx)
				a := &acquisition{waiting: make(chan struct{}), done: make(chan struct{}), cancel: stop}
				observed := &admissionWaitContext{Context: child, waiting: a.waiting}
				go func() {
					a.lease, a.err = NewManager(path, time.Millisecond).Acquire(observed, mode)
					close(a.done)
				}()
				t.Cleanup(func() {
					stop()
					<-a.done
					if a.lease != nil {
						require.NoError(t, a.lease.Release())
					}
				})
				return a
			}
			waitForRetry := func(a *acquisition) {
				select {
				case <-a.waiting:
				case <-a.done:
					t.Fatalf("contender bypassed admission wait: %v", a.err)
				case <-ctx.Done():
					t.Fatal(ctx.Err())
				}
			}
			finish := func(a *acquisition) {
				select {
				case <-a.done:
				case <-ctx.Done():
					t.Fatal(ctx.Err())
				}
			}

			exclusive := start(Exclusive)
			waitForRetry(exclusive) // The existing pool member still holds the gate.
			late := start(AllowConcurrentProcesses)
			waitForRetry(late) // Slot 1 is free, but the exclusive waiter owns admission.
			if cancelExclusive {
				exclusive.cancel()
				finish(exclusive)
				require.ErrorIs(t, exclusive.err, context.Canceled)
				require.Nil(t, exclusive.lease)
			} else {
				require.NoError(t, first.Release())
				finish(exclusive)
				require.NoError(t, exclusive.err)
				require.NoError(t, exclusive.lease.Release())
			}
			finish(late)
			require.NoError(t, late.err)
			require.NotNil(t, late.lease)
		})
	}
}
