// Copyright 2024 Matrix Origin
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//      http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package cdc

import (
	"context"
	"sync"

	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/logutil"
	"go.uber.org/zap"
)

// TransactionManager manages the transaction lifecycle
// Key responsibilities:
// 1. Track transaction state using TransactionTracker
// 2. Interact with Sinker (SendBegin/Commit/Rollback)
// 3. Interact with WatermarkUpdater (update watermark)
// 4. Implement dual-layer safety (tracker + watermark)
//
// Concurrency & Locking:
//   - All PUBLIC methods on TransactionManager are serialized by an internal mutex.
//     This guarantees safe access and mutation of the internal TransactionTracker.
//   - DO NOT call any other PUBLIC TransactionManager API while holding the mutex.
//     If a public method needs to rollback while holding the lock, it MUST call
//     the private rollbackLocked instead of the public RollbackTransaction to avoid
//     re-entrant locking and potential deadlocks.
type TransactionManager struct {
	sinker           Sinker
	watermarkUpdater WatermarkUpdater
	watermarkKey     *WatermarkKey

	// Protects tracker and transactional state transitions
	mu sync.Mutex

	// Current transaction tracker
	tracker *TransactionTracker
}

// NewTransactionManager shares the stream's immutable checkpoint identity.
func NewTransactionManager(sinker Sinker, updater WatermarkUpdater, key *WatermarkKey) *TransactionManager {
	return &TransactionManager{sinker: sinker, watermarkUpdater: updater, watermarkKey: key}
}

// BeginTransaction starts a new transaction
// This should be called when we have data to send
func (tm *TransactionManager) BeginTransaction(ctx context.Context, fromTs, toTs types.TS) error {
	tm.mu.Lock()
	defer tm.mu.Unlock()
	if tm.tracker != nil && tm.tracker.NeedsRollback() {
		logutil.Warn(
			"cdc.txn_manager.begin_with_unfinished",
			zap.String("task-id", tm.watermarkKey.TaskId),
			zap.Uint64("account-id", tm.watermarkKey.AccountId),
			zap.String("db", tm.watermarkKey.DBName),
			zap.String("table", tm.watermarkKey.TableName),
		)
		// Rollback previous transaction first
		if err := tm.rollbackLocked(ctx); err != nil {
			return err
		}
	}

	// Create new tracker
	tm.tracker = NewTransactionTracker(fromTs, toTs)

	// Wait for the target's BEGIN result before allowing any batch to be
	// handed off. A rejected BEGIN must never leave data queued for rollback.
	tm.sinker.SendBegin()
	tm.sinker.SendDummy()

	// Check for errors
	if err := tm.sinker.Error(); err != nil {
		logutil.Error(
			"cdc.txn_manager.send_begin_failed",
			zap.String("task-id", tm.watermarkKey.TaskId),
			zap.Uint64("account-id", tm.watermarkKey.AccountId),
			zap.String("db", tm.watermarkKey.DBName),
			zap.String("table", tm.watermarkKey.TableName),
			zap.Error(err),
		)
		return err
	}

	// Mark as begun
	tm.tracker.MarkBegin()

	logutil.Debug(
		"cdc.txn_manager.begin_success",
		zap.String("task-id", tm.watermarkKey.TaskId),
		zap.Uint64("account-id", tm.watermarkKey.AccountId),
		zap.String("db", tm.watermarkKey.DBName),
		zap.String("table", tm.watermarkKey.TableName),
		zap.String("from-ts", fromTs.ToString()),
		zap.String("to-ts", toTs.ToString()),
	)

	return nil
}

// bufferProgress is shared by committed transactions and rounds without a
// transaction. A successful buffer operation is not a durable checkpoint.
func (tm *TransactionManager) bufferProgress(ctx context.Context, end *types.TS) error {
	return tm.watermarkUpdater.UpdateWatermarkOnly(ctx, tm.watermarkKey, end)
}

// CommitTransaction consumes the transaction once the sink confirms COMMIT.
// A subsequent checkpoint failure cannot be repaired with ROLLBACK.
func (tm *TransactionManager) CommitTransaction(ctx context.Context) error {
	tm.mu.Lock()
	defer tm.mu.Unlock()
	if !tm.tracker.isActive() {
		return nil
	}

	fromTs, toTs := tm.tracker.GetFromTs(), tm.tracker.GetToTs()

	logutil.Debug(
		"cdc.txn_manager.commit_start",
		zap.String("task-id", tm.watermarkKey.TaskId),
		zap.String("db", tm.watermarkKey.DBName),
		zap.String("table", tm.watermarkKey.TableName),
		zap.String("from-ts", fromTs.ToString()),
		zap.String("to-ts", toTs.ToString()),
	)

	// The async sink confirms this COMMIT, not the sink's later close state.
	var err error
	if sink, ok := tm.sinker.(interface {
		commitAndWait(context.Context) commitResult
	}); ok {
		result := sink.commitAndWait(ctx)
		err = result.err
		if err != nil && result.attempted {
			// The driver consumed this Tx. A subsequent ROLLBACK cannot
			// resolve the outcome and may block behind a stopped consumer.
			tm.tracker = nil
			tm.sinker.ClearError()
		}
	} else {
		tm.sinker.SendCommit()
		tm.sinker.SendDummy()
		err = tm.sinker.Error()
	}
	if err != nil {
		logutil.Error(
			"cdc.txn_manager.send_commit_failed",
			zap.String("task-id", tm.watermarkKey.TaskId),
			zap.Uint64("account-id", tm.watermarkKey.AccountId),
			zap.String("db", tm.watermarkKey.DBName),
			zap.String("table", tm.watermarkKey.TableName),
			zap.String("to-ts", toTs.ToString()),
			zap.Error(err),
		)
		return err
	}

	tracker := tm.tracker
	tm.tracker = nil
	tracker.MarkCommit()
	if err := tm.bufferProgress(ctx, &toTs); err != nil {
		return err
	}
	tracker.MarkWatermarkUpdated()

	logutil.Debug(
		"cdc.txn_manager.commit_success",
		zap.String("task-id", tm.watermarkKey.TaskId),
		zap.Uint64("account-id", tm.watermarkKey.AccountId),
		zap.String("db", tm.watermarkKey.DBName),
		zap.String("table", tm.watermarkKey.TableName),
		zap.String("to-ts", toTs.ToString()),
	)

	return nil
}

// RollbackTransaction rolls back the current transaction
func (tm *TransactionManager) RollbackTransaction(ctx context.Context) error {
	tm.mu.Lock()
	defer tm.mu.Unlock()
	return tm.rollbackLocked(ctx)
}

// EnsureCleanup ensures proper transaction cleanup
// This implements the dual-layer safety check:
// Layer 1: Check tracker state (fast, explicit)
// Layer 2: Verify watermark (reliable, persistent)
func (tm *TransactionManager) EnsureCleanup(ctx context.Context) error {
	tm.mu.Lock()
	defer tm.mu.Unlock()
	if tm.tracker == nil {
		return nil
	}

	// Layer 1: Check explicit transaction state
	if tm.tracker.NeedsRollback() {
		logutil.Warn(
			"cdc.txn_manager.ensure_cleanup_tracker_needs_rollback",
			zap.String("task-id", tm.watermarkKey.TaskId),
			zap.Uint64("account-id", tm.watermarkKey.AccountId),
			zap.String("db", tm.watermarkKey.DBName),
			zap.String("table", tm.watermarkKey.TableName),
		)
		return tm.rollbackLocked(ctx)
	}

	// Layer 2: Verify watermark (dual-layer safety)
	toTs := tm.tracker.GetToTs()
	current, err := tm.watermarkUpdater.GetFromCache(ctx, tm.watermarkKey)

	if err != nil {
		// Even if GetFromCache fails, use tracker state
		logutil.Warn(
			"cdc.txn_manager.ensure_cleanup_get_from_cache_failed",
			zap.String("task-id", tm.watermarkKey.TaskId),
			zap.Uint64("account-id", tm.watermarkKey.AccountId),
			zap.String("db", tm.watermarkKey.DBName),
			zap.String("table", tm.watermarkKey.TableName),
			zap.Error(err),
		)
		// Fallback to tracker state
		if tm.tracker.hasBegin && !tm.tracker.hasCommitted {
			return tm.rollbackLocked(ctx)
		}
		return nil
	}

	// Final guard: Even if tracker says committed, but watermark not updated
	if !current.Equal(&toTs) && tm.tracker.hasBegin {
		logutil.Error(
			"cdc.txn_manager.ensure_cleanup_watermark_mismatch",
			zap.String("task-id", tm.watermarkKey.TaskId),
			zap.Uint64("account-id", tm.watermarkKey.AccountId),
			zap.String("db", tm.watermarkKey.DBName),
			zap.String("table", tm.watermarkKey.TableName),
			zap.String("expected", toTs.ToString()),
			zap.String("actual", current.ToString()),
		)
		return tm.rollbackLocked(ctx)
	}

	return nil
}

// GetTracker returns the current transaction tracker
func (tm *TransactionManager) GetTracker() *TransactionTracker {
	tm.mu.Lock()
	defer tm.mu.Unlock()
	return tm.tracker
}

// Reset resets the transaction manager for a new transaction
func (tm *TransactionManager) Reset() {
	tm.mu.Lock()
	defer tm.mu.Unlock()
	tm.tracker = nil
}

// rollbackLocked rolls back the current transaction.
// NOTE: tm.mu MUST be held by the caller.
// This function is INTERNAL-ONLY and is used to avoid re-entrancy/deadlocks
// when a public method needs to perform a rollback while already holding tm.mu.
func (tm *TransactionManager) rollbackLocked(ctx context.Context) error {
	if tm.tracker == nil {
		logutil.Warn(
			"cdc.txn_manager.rollback_without_tracker",
			zap.String("task-id", tm.watermarkKey.TaskId),
			zap.Uint64("account-id", tm.watermarkKey.AccountId),
			zap.String("db", tm.watermarkKey.DBName),
			zap.String("table", tm.watermarkKey.TableName),
		)
		return nil
	}

	if !tm.tracker.hasBegin {
		logutil.Debug(
			"cdc.txn_manager.rollback_without_begin",
			zap.String("task-id", tm.watermarkKey.TaskId),
			zap.Uint64("account-id", tm.watermarkKey.AccountId),
			zap.String("db", tm.watermarkKey.DBName),
			zap.String("table", tm.watermarkKey.TableName),
		)
		return nil
	}

	if tm.tracker.hasRolledBack {
		logutil.Debug(
			"cdc.txn_manager.already_rolled_back",
			zap.String("task-id", tm.watermarkKey.TaskId),
			zap.Uint64("account-id", tm.watermarkKey.AccountId),
			zap.String("db", tm.watermarkKey.DBName),
			zap.String("table", tm.watermarkKey.TableName),
		)
		return nil
	}

	// Clear any previous errors before rollback
	tm.sinker.ClearError()

	// Send ROLLBACK to sinker
	tm.sinker.SendRollback()
	// Send dummy to ensure ROLLBACK is sent
	tm.sinker.SendDummy()

	// Check for errors
	if err := tm.sinker.Error(); err != nil {
		logutil.Error(
			"cdc.txn_manager.send_rollback_failed",
			zap.String("task-id", tm.watermarkKey.TaskId),
			zap.Uint64("account-id", tm.watermarkKey.AccountId),
			zap.String("db", tm.watermarkKey.DBName),
			zap.String("table", tm.watermarkKey.TableName),
			zap.Error(err),
		)
		// Mark as rolled back even if it failed
		// to avoid infinite retry loops
		tm.tracker.MarkRollback()
		// Keep tracker to ensure EnsureCleanup is idempotent
		// BeginTransaction will clear it when starting a new transaction
		return err
	}

	// Mark tracker as rolled back
	tm.tracker.MarkRollback()

	// Keep tracker instead of setting to nil
	// Reason: This ensures EnsureCleanup is idempotent - if called again,
	// it will see hasRolledBack == true and won't trigger another rollback.
	// BeginTransaction will clear the tracker when starting a new transaction
	// (either for retry of same data or new data range).

	logutil.Debug(
		"cdc.txn_manager.rollback_success",
		zap.String("task-id", tm.watermarkKey.TaskId),
		zap.Uint64("account-id", tm.watermarkKey.AccountId),
		zap.String("db", tm.watermarkKey.DBName),
		zap.String("table", tm.watermarkKey.TableName),
	)

	return nil
}
