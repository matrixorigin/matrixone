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

// Package clusteradmission serializes complete in-process test clusters across
// test binaries sharing a runner. A process may acquire more than one lease so
// tests that intentionally run multiple clusters together keep working.
package clusteradmission

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"sync"
	"time"

	"github.com/gofrs/flock"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
)

const (
	lockFilename      = "mo-test-cluster-lifecycle.lock"
	retryDelay        = 50 * time.Millisecond
	admissionSlotsEnv = "MO_TEST_CLUSTER_ADMISSION_SLOTS"
)

var processAdmission = newManagerWithSlots(
	filepath.Join(os.TempDir(), lockFilename),
	retryDelay,
	admissionSlotsFromEnv(),
)

func admissionSlotsFromEnv() int {
	value := os.Getenv(admissionSlotsEnv)
	if value == "" {
		return 1
	}
	slots, err := strconv.Atoi(value)
	if err != nil || slots < 1 {
		panic(fmt.Sprintf("invalid %s=%q: must be a positive integer", admissionSlotsEnv, value))
	}
	return slots
}

// Lease represents one complete test cluster owned by the current process.
// Release is idempotent. The process's runner-wide slot is released after the
// process's last active lease is released, or automatically when it exits.
type Lease struct {
	mu       sync.Mutex
	manager  *manager
	released bool
}

// Acquire waits for one runner-wide admission slot. Further acquisitions in
// the same process are reentrant and share that slot.
func Acquire(ctx context.Context) (*Lease, error) {
	return processAdmission.acquire(ctx)
}

// Release relinquishes this cluster's share of the process admission.
func (l *Lease) Release() error {
	if l == nil {
		return nil
	}

	l.mu.Lock()
	defer l.mu.Unlock()
	if l.released {
		return nil
	}
	if err := l.manager.release(); err != nil {
		return err
	}
	l.released = true
	return nil
}

type manager struct {
	mu             sync.Mutex
	path           string
	retryDelay     time.Duration
	slots          int
	lock           *flock.Flock
	sharedGuard    *flock.Flock
	lockPath       string
	references     int
	cleanupPending bool
	closeFn        func(*flock.Flock) error
}

func newManager(path string, delay time.Duration) *manager {
	return newManagerWithSlots(path, delay, 1)
}

func newManagerWithSlots(path string, delay time.Duration, slots int) *manager {
	if delay <= 0 {
		delay = retryDelay
	}
	if slots < 1 {
		slots = 1
	}
	return &manager{
		path: path, retryDelay: delay, slots: slots,
		closeFn: func(lock *flock.Flock) error { return lock.Close() },
	}
}

func (m *manager) pathForSlot(slot int) string {
	return m.path + "." + strconv.Itoa(slot)
}

func (m *manager) acquire(ctx context.Context) (*Lease, error) {
	if ctx == nil {
		return nil, moerr.NewInvalidInputNoCtx("cluster admission requires a context")
	}

	m.mu.Lock()
	defer m.mu.Unlock()
	if m.references > 0 {
		if m.cleanupPending {
			if err := m.finishRelease(); err != nil {
				return nil, errors.Join(
					moerr.NewInternalErrorNoCtxf("retry test cluster admission cleanup %s", m.path),
					err,
				)
			}
		} else {
			m.references++
			return &Lease{manager: m}, nil
		}
	}
	if m.slots == 1 {
		return m.acquireExclusive(ctx)
	}
	return m.acquireSlot(ctx)
}

// acquireExclusive takes the runner-wide exclusive guard. Multi-slot holders
// take a shared guard on the same file, so mixed slot configurations cannot
// bypass exclusive execution.
func (m *manager) acquireExclusive(ctx context.Context) (*Lease, error) {
	ticker := time.NewTicker(m.retryDelay)
	defer ticker.Stop()
	for {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		lock := flock.New(m.path)
		locked, err := lock.TryLock()
		if err != nil {
			return nil, errors.Join(
				moerr.NewInternalErrorNoCtxf("acquire exclusive test cluster admission %s", m.path),
				err,
				lock.Close(),
			)
		}
		if locked {
			if err := ctx.Err(); err != nil {
				return nil, errors.Join(err, lock.Close())
			}
			m.lock = lock
			m.lockPath = m.path
			m.references = 1
			return &Lease{manager: m}, nil
		}
		if err := lock.Close(); err != nil {
			return nil, errors.Join(
				moerr.NewInternalErrorNoCtxf("close test cluster admission %s", m.path),
				err,
			)
		}
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-ticker.C:
		}
	}
}

func (m *manager) acquireSlot(ctx context.Context) (*Lease, error) {
	ticker := time.NewTicker(m.retryDelay)
	defer ticker.Stop()
	for {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		guard := flock.New(m.path)
		shared, err := guard.TryRLock()
		if err != nil {
			return nil, errors.Join(
				moerr.NewInternalErrorNoCtxf("acquire shared test cluster admission %s", m.path),
				err,
				guard.Close(),
			)
		}
		if shared {
			for slot := 0; slot < m.slots; slot++ {
				path := m.pathForSlot(slot)
				lock := flock.New(path)
				locked, err := lock.TryLock()
				if err != nil {
					return nil, errors.Join(
						moerr.NewInternalErrorNoCtxf("acquire test cluster admission %s", path),
						err,
						lock.Close(),
						guard.Close(),
					)
				}
				if locked {
					if err := ctx.Err(); err != nil {
						return nil, errors.Join(err, lock.Close(), guard.Close())
					}
					m.lock = lock
					m.sharedGuard = guard
					m.lockPath = path
					m.references = 1
					return &Lease{manager: m}, nil
				}
				if err := lock.Close(); err != nil {
					return nil, errors.Join(
						moerr.NewInternalErrorNoCtxf("close test cluster admission %s", path),
						err,
						guard.Close(),
					)
				}
			}
		}
		if err := guard.Close(); err != nil {
			return nil, errors.Join(
				moerr.NewInternalErrorNoCtxf("release shared test cluster admission %s", m.path),
				err,
			)
		}
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-ticker.C:
		}
	}
}

func (m *manager) release() error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.references <= 0 || (m.lock == nil && m.sharedGuard == nil) {
		return moerr.NewInvalidStateNoCtxf("test cluster admission %s has no active lease", m.path)
	}
	if m.references > 1 {
		m.references--
		return nil
	}
	m.cleanupPending = true
	return m.finishRelease()
}

// finishRelease closes all admission state for the last lease. Any failure
// leaves cleanupPending set, so a later Acquire must finish cleanup before it
// can issue a fresh lease instead of bypassing admission reentrantly.
func (m *manager) finishRelease() error {
	if m.lock != nil {
		if err := m.closeFn(m.lock); err != nil {
			return errors.Join(
				moerr.NewInternalErrorNoCtxf("release test cluster admission %s", m.lockPath),
				err,
			)
		}
	}
	if m.sharedGuard != nil {
		if err := m.closeFn(m.sharedGuard); err != nil {
			// The slot was released, but the shared guard remains owned so the
			// failed cleanup can be retried without losing exclusivity.
			m.lock = nil
			return errors.Join(
				moerr.NewInternalErrorNoCtxf("release shared test cluster admission %s", m.path),
				err,
			)
		}
	}
	m.lock = nil
	m.sharedGuard = nil
	m.lockPath = ""
	m.references = 0
	m.cleanupPending = false
	return nil
}
