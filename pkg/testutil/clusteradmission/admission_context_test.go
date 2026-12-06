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
	"context"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

type acquisitionResult struct {
	lease *Lease
	err   error
}

type observedContext struct {
	context.Context
	once    sync.Once
	checked chan struct{}
}

func (c *observedContext) Err() error {
	err := c.Context.Err()
	c.once.Do(func() { close(c.checked) })
	return err
}

func (c *observedContext) Done() <-chan struct{} {
	done := c.Context.Done()
	c.once.Do(func() { close(c.checked) })
	return done
}

func TestConcurrentAcquireHonorsContext(t *testing.T) {
	for _, exclusive := range []bool{false, true} {
		t.Run(map[bool]string{false: "slot", true: "exclusive"}[exclusive], func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "cluster.lock")
			blocker := newManagerWithSlots(path, time.Millisecond, 1)
			blockerLease, err := blocker.acquire(context.Background())
			require.NoError(t, err)
			releaseBlocker := sync.OnceFunc(func() { _ = blockerLease.Release() })
			t.Cleanup(releaseBlocker)
			waiter := newManagerWithSlots(path, time.Millisecond, 2)
			acquire := waiter.acquire
			if exclusive {
				acquire = waiter.acquireRunnerExclusive
			}
			firstCtx, cancelFirst := context.WithCancel(context.Background())
			t.Cleanup(cancelFirst)
			first := make(chan acquisitionResult, 1)
			go func() {
				lease, err := acquire(firstCtx)
				first <- acquisitionResult{lease, err}
			}()
			require.Eventually(t, func() bool {
				if waiter.mu.TryLock() {
					waiter.mu.Unlock()
					return false
				}
				return true
			}, 5*time.Second, time.Millisecond, "first acquisition must be waiting for the external guard")

			secondBase, cancelSecond := context.WithCancel(context.Background())
			secondCtx := &observedContext{Context: secondBase, checked: make(chan struct{})}
			second := make(chan acquisitionResult, 1)
			go func() {
				lease, err := acquire(secondCtx)
				second <- acquisitionResult{lease, err}
			}()
			select {
			case <-secondCtx.checked:
			case <-time.After(2 * time.Second):
				t.Error("second acquisition did not check its context while the manager was busy")
			}
			cancelSecond()
			var secondResult acquisitionResult
			returned := false
			select {
			case secondResult = <-second:
				returned = true
				require.ErrorIs(t, secondResult.err, context.Canceled)
				require.Nil(t, secondResult.lease)
			case <-time.After(2 * time.Second):
				t.Error("canceled acquisition waited for another acquisition's external lock")
			}

			releaseBlocker()
			var firstResult acquisitionResult
			select {
			case firstResult = <-first:
			case <-time.After(5 * time.Second):
				t.Fatal("first acquisition did not finish after the guard was released")
			}
			require.NoError(t, firstResult.err)
			require.NotNil(t, firstResult.lease)
			if !returned {
				select {
				case secondResult = <-second:
				case <-time.After(5 * time.Second):
					t.Fatal("canceled acquisition did not finish after the guard was released")
				}
				if secondResult.lease != nil {
					require.NoError(t, secondResult.lease.Release())
				}
			}
			canceled, cancel := context.WithCancel(context.Background())
			cancel()
			reentrant, err := acquire(canceled)
			if reentrant != nil {
				require.NoError(t, reentrant.Release())
			}
			require.ErrorIs(t, err, context.Canceled)
			require.NoError(t, firstResult.lease.Release())
		})
	}
}
