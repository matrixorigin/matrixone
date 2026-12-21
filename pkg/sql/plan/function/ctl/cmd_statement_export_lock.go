// Copyright 2022 Matrix Origin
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

package ctl

import (
	"context"
	"strconv"
	"strings"
	"time"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/defines"
	"github.com/matrixorigin/matrixone/pkg/lockservice"
	"github.com/matrixorigin/matrixone/pkg/pb/lock"
	"github.com/matrixorigin/matrixone/pkg/pb/timestamp"
	"github.com/matrixorigin/matrixone/pkg/vm/engine"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
)

// Reserve 256 synthetic lock table IDs, disjoint from user advisory locks and
// table-dump locks. These IDs are never used as physical storage table IDs.
const statementExportLockBase uint64 = (1 << 62) + 256

func handleStatementExportLock(proc *process.Process, service serviceType, parameter string, _ requestSender) (Result, error) {
	ctx := proc.Ctx
	account, err := defines.GetAccountId(ctx)
	if err != nil || service != cn || account != 0 || proc.GetSessionInfo().User != "mo_logger" {
		return Result{}, moerr.NewInvalidInput(ctx, "statement export lock requires the system logger on CN")
	}
	shardText, mode, ok := strings.Cut(parameter, ":")
	shard, err := strconv.ParseUint(shardText, 10, 8)
	if !ok || err != nil || (mode != "write" && mode != "replay") {
		return Result{}, moerr.NewInvalidInput(ctx, "invalid statement export lock shard or mode")
	}
	op := proc.GetTxnOperator()
	if op == nil || !op.TxnOptions().ByBegin || !op.Txn().IsPessimistic() || !op.Txn().IsRCIsolation() {
		return Result{}, moerr.NewInvalidInput(ctx, "statement export lock requires an explicit pessimistic RC transaction")
	}
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	txn := op.Txn()
	ls := proc.GetLockService()
	if ls == nil {
		return Result{}, moerr.NewInternalError(ctx, "statement export lock service unavailable")
	}
	if txn.LockService != ls.GetServiceID() {
		ls = lockservice.GetLockServiceByServiceID(txn.LockService)
	}
	tableID := statementExportLockBase + shard
	rows := [][]byte{[]byte("statement-export")}
	options := lock.LockOptions{Granularity: lock.Granularity_Row, Mode: lock.LockMode_Exclusive, Policy: lock.WaitPolicy_Wait, SnapShotTs: op.CreateTS()}
	key := op.AddWaitLock(tableID, rows, options)
	defer op.RemoveWaitLock(key)
	result, err := ls.Lock(ctx, tableID, rows, txn.ID, options)
	if err != nil {
		return Result{}, err
	}
	// Register the binding on the owning transaction. Commit admission validates
	// it at TN and transaction cleanup (including unknown commits) owns unlock.
	if err = op.AddLockTable(result.LockedOn); err != nil {
		return Result{}, err
	}
	if mode == "replay" {
		// A lock table may have moved to a new owner. Obtain a TN publication
		// frontier after locking instead of relying solely on its timestamp.
		minTS := result.Timestamp
		if previous := op.Txn().SnapshotTS.Prev(); previous.Greater(minTS) {
			minTS = previous
		}
		frontier, err := statementExportSnapshot(ctx, proc.GetSessionInfo().StorageEngine, minTS)
		if err != nil {
			return Result{}, err
		}
		if err = op.UpdateSnapshot(ctx, frontier); err != nil {
			return Result{}, err
		}
		snapshot := op.Txn().SnapshotTS
		if !snapshot.Greater(frontier) {
			return Result{}, moerr.NewInternalError(ctx, "statement export snapshot did not advance")
		}
		// The transaction waiter may select a newer timestamp than requested.
		// Check the actual replay watermark for that exact snapshot as well.
		if err = waitStatementExportApplied(ctx, statementExportEngine(proc.GetSessionInfo().StorageEngine), snapshot.Prev()); err != nil {
			return Result{}, err
		}
	}
	return Result{Method: "STATEMENTEXPORTLOCK", Data: "OK"}, nil
}

func statementExportEngine(storage engine.Engine) engine.Engine {
	for {
		wrapper, ok := storage.(*engine.EntireEngine)
		if !ok {
			break
		}
		storage = wrapper.Engine
	}
	return storage
}

func statementExportSnapshot(ctx context.Context, storage engine.Engine, minTS timestamp.Timestamp) (timestamp.Timestamp, error) {
	storage = statementExportEngine(storage)
	barrier, ok := storage.(engine.LogtailReadBarrier)
	if !ok {
		return timestamp.Timestamp{}, moerr.NewInternalError(ctx, "statement export logtail barrier unavailable")
	}
	frontier, err := barrier.AcquireLogtailReadBarrier(ctx)
	if err != nil {
		return timestamp.Timestamp{}, err
	}
	if frontier.IsEmpty() {
		return timestamp.Timestamp{}, moerr.NewInternalError(ctx, "empty statement export logtail barrier")
	}
	if minTS.Greater(frontier) {
		frontier = minTS
	}
	return frontier, nil
}

// The regular transaction timestamp waiter is monotone across replay resets.
// Confirm the actual current-generation applied timestamp before reading.
func waitStatementExportApplied(ctx context.Context, storage engine.Engine, target timestamp.Timestamp) error {
	if waiter, ok := storage.(interface {
		WaitLogtailAppliedSnapshot(context.Context, timestamp.Timestamp) (timestamp.Timestamp, error)
	}); ok {
		applied, err := waiter.WaitLogtailAppliedSnapshot(ctx, target)
		if err != nil {
			return err
		}
		if !applied.Greater(target) {
			return moerr.NewInternalError(ctx, "statement export logtail snapshot did not advance")
		}
		return nil
	}
	// Main exposes admission time as the minimum of the published watermark
	// and the current replay generation's applied timestamp.
	admission, ok := storage.(interface {
		LatestLogtailAdmissionTime(context.Context) (timestamp.Timestamp, error)
	})
	if !ok {
		return moerr.NewInternalError(ctx, "statement export applied logtail watermark unavailable")
	}
	ticker := time.NewTicker(10 * time.Millisecond)
	defer ticker.Stop()
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		applied, err := admission.LatestLogtailAdmissionTime(ctx)
		if err != nil {
			return err
		}
		if !applied.IsEmpty() && applied.GreaterEq(target) {
			return nil
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-ticker.C:
		}
	}
}
