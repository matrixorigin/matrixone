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
	"golang.org/x/sys/unix"
)

const (
	lockFilename      = "mo-test-cluster-lifecycle.lock"
	retryDelay        = 50 * time.Millisecond
	admissionSlotsEnv = "MO_TEST_CLUSTER_ADMISSION_SLOTS"
	maxAdmissionSlots = 4
)

var processAdmission = newManagerWithSlots(
	filepath.Join(os.TempDir(), lockFilename),
	retryDelay,
	admissionSlotsFromEnv(),
)

func init() {
	// Only the process-wide manager uses the runner's shared lock.
	if os.Getenv("MO_COVERAGE_ADMISSION_EVENTS") == "1" {
		// Frame each record in one write. go test -json splits stdout by
		// line, and another goroutine may have left a partial line.
		processAdmission.report = func(state string) {
			_, _ = os.Stdout.WriteString("\nMO_CLUSTER_ADMISSION " + state + "\n")
		}
	}
}

func admissionSlotsFromEnv() int {
	value := os.Getenv(admissionSlotsEnv)
	if value == "" {
		return 1
	}
	slots, err := strconv.Atoi(value)
	if err != nil || slots < 1 || slots > maxAdmissionSlots {
		panic(fmt.Sprintf("invalid %s=%q: must be an integer from 1 through %d", admissionSlotsEnv, value, maxAdmissionSlots))
	}
	return slots
}

// Lease represents one complete test cluster owned by the current process.
// Release is idempotent. The process's runner-wide slot is released after the
// process's last active lease is released, or automatically when it exits.
type Lease struct {
	mu         sync.Mutex
	manager    *manager
	generation uint64
	released   bool
}

// Acquire waits for one runner-wide admission slot. Slot-based acquisitions
// are reentrant in-process; exclusive fixtures cannot be mixed with them.
func Acquire(ctx context.Context) (*Lease, error) {
	return processAdmission.acquire(ctx)
}

// AcquireExclusive takes runner-wide exclusive admission regardless of the
// configured slot count. Exclusive and slot-based fixtures cannot mix in-process.
func AcquireExclusive(ctx context.Context) (*Lease, error) {
	return processAdmission.acquireRunnerExclusive(ctx)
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
	if err := l.manager.release(l.generation); err != nil {
		return err
	}
	l.released = true
	return nil
}

type manager struct {
	mu               sync.Mutex
	path             string
	retryDelay       time.Duration
	slots            int
	generation       uint64
	lock             *flock.Flock
	sharedGuard      *flock.Flock
	lockPath         string
	references       int
	exclusiveFixture bool
	cleanupPending   bool
	closeFn          func(*flock.Flock) error
	report           func(string)
	waiting          bool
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

// lockContext lets a canceled acquisition leave even when another goroutine
// holds the manager lock while waiting for a runner-wide file lock.
func (m *manager) lockContext(ctx context.Context) error {
	if ctx.Done() == nil {
		m.mu.Lock()
		return nil
	}
	if m.mu.TryLock() {
		return nil
	}
	ticker := time.NewTicker(m.retryDelay)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-ticker.C:
			if m.mu.TryLock() {
				return nil
			}
		}
	}
}

func (m *manager) acquire(ctx context.Context) (*Lease, error) {
	return m.acquireFixture(ctx, false)
}

func (m *manager) acquireRunnerExclusive(ctx context.Context) (*Lease, error) {
	return m.acquireFixture(ctx, true)
}

// Only emit a wait on actual contention. The same attempt may wait for the
// exclusive intent and then the guard. All transitions run under m.mu.
func (m *manager) reportWait() {
	if m.report != nil && !m.waiting {
		m.waiting = true
		m.report("waiting")
	}
}

func (m *manager) acquireFixture(ctx context.Context, exclusive bool) (*Lease, error) {
	if ctx == nil {
		return nil, moerr.NewInvalidInputNoCtx("cluster admission requires a context")
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if err := m.lockContext(ctx); err != nil {
		return nil, err
	}
	defer m.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if m.references > 0 {
		if m.cleanupPending {
			if err := m.finishRelease(); err != nil {
				return nil, errors.Join(
					moerr.NewInternalErrorNoCtxf("retry test cluster admission cleanup %s", m.path),
					err,
				)
			}
		} else {
			if m.exclusiveFixture != exclusive {
				return nil, moerr.NewInvalidStateNoCtx("cannot mix slot-based and exclusive test fixtures in one process")
			}
			m.references++
			return &Lease{manager: m, generation: m.generation}, nil
		}
	}
	var lease *Lease
	var err error
	if exclusive || m.slots == 1 {
		lease, err = m.acquireExclusive(ctx)
	} else {
		lease, err = m.acquireSlot(ctx)
	}
	if err == nil {
		m.exclusiveFixture = exclusive
		if m.report != nil {
			m.report("held")
		}
	} else if m.waiting {
		m.report("idle")
	}
	m.waiting = false
	return lease, err
}

// acquireExclusive publishes its pending request before waiting for the
// runner-wide guard. New slot requests wait for existing holders to drain;
// in-flight and reentrant acquisitions keep their existing semantics.
func (m *manager) acquireExclusive(ctx context.Context) (*Lease, error) {
	intent, err := m.acquireExclusiveIntent(ctx)
	if err != nil {
		return nil, err
	}
	lease, err := m.acquireExclusiveGuard(ctx)
	if closeErr := intent.Close(); closeErr != nil {
		closeErr = errors.Join(moerr.NewInternalErrorNoCtxf("release exclusive test cluster intent %s", m.path), closeErr)
		if lease != nil {
			m.cleanupPending = true
			closeErr = errors.Join(closeErr, m.finishRelease())
			lease = nil
		}
		err = errors.Join(err, closeErr)
	}
	return lease, err
}

func (m *manager) acquireExclusiveGuard(ctx context.Context) (*Lease, error) {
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
			return &Lease{manager: m, generation: m.generation}, nil
		}
		if err := lock.Close(); err != nil {
			return nil, errors.Join(
				moerr.NewInternalErrorNoCtxf("close test cluster admission %s", m.path),
				err,
			)
		}
		m.reportWait()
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
		pending, err := m.exclusiveIntentPending()
		if err != nil {
			return nil, err
		}
		if pending {
			m.reportWait()
			select {
			case <-ctx.Done():
				return nil, ctx.Err()
			case <-ticker.C:
				continue
			}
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
					return &Lease{manager: m, generation: m.generation}, nil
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
		m.reportWait()
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-ticker.C:
		}
	}
}

func (m *manager) release(generation uint64) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if generation != m.generation {
		// Cleanup recovery may have issued a newer lease. An old lease is
		// already retired and must not release that newer acquisition.
		return nil
	}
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
	m.exclusiveFixture = false
	m.generation++
	m.cleanupPending = false
	if m.report != nil {
		m.report("idle")
	}
	return nil
}

// acquireExclusiveIntent publishes a waiting exclusive request through an
// open-file-description lock. Slot requests can inspect it without taking a
// competing lock. Closing its descriptor or process exit releases it.
func (m *manager) acquireExclusiveIntent(ctx context.Context) (*os.File, error) {
	path := m.path + ".intent"
	file, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR, 0o600)
	if err != nil {
		return nil, errors.Join(moerr.NewInternalErrorNoCtxf("open exclusive test cluster intent %s", path), err)
	}
	ticker := time.NewTicker(m.retryDelay)
	defer ticker.Stop()
	for {
		if err := ctx.Err(); err != nil {
			return nil, errors.Join(err, file.Close())
		}
		lock := unix.Flock_t{Type: unix.F_WRLCK, Whence: 0}
		err := unix.FcntlFlock(file.Fd(), ofdSetLock, &lock)
		if err == nil {
			return file, nil
		}
		if !errors.Is(err, unix.EAGAIN) && !errors.Is(err, unix.EACCES) {
			return nil, errors.Join(moerr.NewInternalErrorNoCtxf("acquire exclusive test cluster intent %s", path), err, file.Close())
		}
		m.reportWait()
		select {
		case <-ctx.Done():
			return nil, errors.Join(ctx.Err(), file.Close())
		case <-ticker.C:
		}
	}
}

func (m *manager) exclusiveIntentPending() (bool, error) {
	file, err := os.OpenFile(m.path+".intent", os.O_CREATE|os.O_RDWR, 0o600)
	if err != nil {
		return false, errors.Join(moerr.NewInternalErrorNoCtxf("open exclusive test cluster intent %s", m.path), err)
	}
	lock := unix.Flock_t{Type: unix.F_RDLCK, Whence: 0}
	err = unix.FcntlFlock(file.Fd(), ofdGetLock, &lock)
	if err = errors.Join(err, file.Close()); err != nil {
		return false, errors.Join(moerr.NewInternalErrorNoCtxf("inspect exclusive test cluster intent %s", m.path), err)
	}
	return lock.Type != unix.F_UNLCK, nil
}
