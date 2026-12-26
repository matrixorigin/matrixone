// Copyright 2023 Matrix Origin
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

package incrservice

import (
	"context"
	"errors"
	"fmt"
	"time"

	"go.uber.org/zap"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/runtime"
	"github.com/matrixorigin/matrixone/pkg/common/sqlquote"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/defines"
	"github.com/matrixorigin/matrixone/pkg/internal/sqlcompat"
	"github.com/matrixorigin/matrixone/pkg/lockservice"
	"github.com/matrixorigin/matrixone/pkg/pb/api"
	"github.com/matrixorigin/matrixone/pkg/pb/timestamp"
	"github.com/matrixorigin/matrixone/pkg/txn/client"
	"github.com/matrixorigin/matrixone/pkg/util/executor"
)

var (
	database      = "mo_catalog"
	incrTableName = "mo_increment_columns"
)

func (c AutoColumn) getInsertSQL() string {
	return fmt.Sprintf(`insert into %s(table_id, col_name, col_index, offset, step)
		values(%d, '%s', %d, %d, %d)`,
		incrTableName,
		c.TableID,
		sqlquote.EscapeString(sqlcompat.ToLower(c.ColName)),
		c.ColIndex,
		c.Offset,
		c.Step)
}

type sqlStore struct {
	ls          lockservice.LockService
	exec        executor.SQLExecutor
	waitLogtail func(context.Context, timestamp.Timestamp) (timestamp.Timestamp, error)
}

// A failed visibility wait cannot roll back an independent allocation.
// Keep the grant and its waiter, never the transaction or caller context.
type pendingAllocation struct {
	*executor.CommitVisibilityError
	from, to uint64
	wait     func(context.Context, timestamp.Timestamp) (timestamp.Timestamp, error)
}

func (g *pendingAllocation) Unwrap() error { return g.CommitVisibilityError }

func (g pendingAllocation) await(ctx context.Context) error {
	if g.wait == nil {
		return &g
	}
	ctx, cancel := context.WithTimeoutCause(ctx, 30*time.Second, moerr.CauseAllocate)
	defer cancel()
	if _, err := g.wait(ctx, g.CommitTS); err != nil {
		// The previous error may still be held by another waiter.
		g.CommitVisibilityError = &executor.CommitVisibilityError{CommitTS: g.CommitTS, Err: moerr.AttachCause(ctx, err)}
		return &g
	}
	return nil
}

func NewSQLStore(
	exec executor.SQLExecutor,
	ls lockservice.LockService,
	waitLogtail func(context.Context, timestamp.Timestamp) (timestamp.Timestamp, error),
) (IncrValueStore, error) {
	return &sqlStore{
		exec:        exec,
		ls:          ls,
		waitLogtail: waitLogtail,
	}, nil
}

func (s *sqlStore) Create(
	ctx context.Context,
	tableID uint64,
	cols []AutoColumn,
	txnOp client.TxnOperator) error {
	opts := executor.Options{}.
		WithDatabase(database).
		WithTxn(txnOp).
		WithWaitCommittedLogApplied()
	if txnOp != nil {
		opts = opts.WithDisableIncrStatement()
	} else {
		opts = opts.WithEnableTrace().WithDisableWaitPaused()
	}

	return s.exec.ExecTxn(
		ctx,
		func(te executor.TxnExecutor) error {
			for _, col := range cols {
				res, err := te.Exec(col.getInsertSQL(), executor.StatementOption{})
				if err != nil {
					return err
				}
				res.Close()
			}
			return nil
		},
		opts)
}

func (s *sqlStore) Allocate(
	ctx context.Context,
	tableID uint64,
	colName string,
	count int,
	txnOp client.TxnOperator,
) (uint64, uint64, timestamp.Timestamp, error) {
	return s.allocate(ctx, tableID, colName, func(current, step uint64) (uint64, error) {
		return getNext(current, count, int(step)), nil
	}, txnOp)
}

func (s *sqlStore) AllocateBatch(
	ctx context.Context,
	tableID uint64,
	colName string,
	plan func(uint64, uint64) (uint64, error),
	txnOp client.TxnOperator,
) (timestamp.Timestamp, error) {
	_, _, ts, err := s.allocate(ctx, tableID, colName, plan, txnOp)
	return ts, err
}

// planRecheckError identifies a plan failure before any conditional write.
type planRecheckError struct{ error }

func (e *planRecheckError) Unwrap() error { return e.error }

func (s *sqlStore) allocate(
	ctx context.Context,
	tableID uint64,
	colName string,
	plan func(uint64, uint64) (uint64, error),
	txnOp client.TxnOperator,
) (uint64, uint64, timestamp.Timestamp, error) {
	var current, next, step uint64
	independent := txnOp == nil

	view, fenced := ctx.Value(autoIncrementEpochKey{}).(autoIncrementEpoch)
	fenced = fenced && txnOp == nil
	fetchSQL := fmt.Sprintf(`select offset, step from %s where table_id = %d and col_name = '%s' for update`,
		incrTableName,
		tableID,
		sqlquote.EscapeString(colName))
	opts := executor.Options{}.
		WithDatabase(database).
		WithTxn(txnOp).
		WithStatementOption(executor.StatementOption{}.WithDisableLog()).
		WithWaitCommittedLogApplied() // make sure the update is visible to the subsequence txn, wait log tail applied
	if txnOp != nil {
		opts = opts.WithDisableIncrStatement()
	} else {
		opts = opts.WithEnableTrace().WithDisableWaitPaused()
	}

	retryCnt := 3
	for {
		if err := ctx.Err(); err != nil {
			return 0, 0, timestamp.Timestamp{}, err
		}
		retry := false
		ok := false
		var recheck *planRecheckError
		err := s.exec.ExecTxn(
			ctx,
			func(te executor.TxnExecutor) error {
				txnOp = te.Txn()
				start := time.Now()
				res, err := te.Exec(fetchSQL, executor.StatementOption{}.WithDisableLog())
				if err != nil {
					return err
				}
				var rows int
				current, step, rows = readSingleOffsetStep(res)
				res.Close()

				if rows != 1 {
					if err := ctx.Err(); err != nil {
						return err
					}
					// A background reservation can outlive the table replaced
					// by COPY or DELETE. A missing row invalidates its lease.
					if fenced && rows == 0 {
						return moerr.NewTxnNeedRetryWithDefChanged(ctx)
					}
					accountID, err := defines.GetAccountId(ctx)
					if err != nil {
						return err
					}

					fields := []zap.Field{zap.String("fetch-sql", fetchSQL),
						zap.Any("account", accountID),
						zap.Uint64("table", tableID),
						zap.String("col", colName),
						zap.Int("rows", rows),
						zap.Duration("cost", time.Since(start)),
						zap.Bool("ctx-done", ctx.Err() != nil)}

					retry = true
					if retryCnt > 0 {
						retryCnt--
						getLogger(s.ls.GetConfig().ServiceID).Error("read incr record invalid", fields...)
						return moerr.NewTxnNeedRetryNoCtx()
					} else if rows == 0 {
						retry = false
						return moerr.NewTxnNeedRetryWithDefChanged(ctx)
					} else {
						getLogger(s.ls.GetConfig().ServiceID).Fatal("BUG: read incr record invalid", fields...)
					}
				}

				// ALTER updates both the allocator row and mo_tables. Check after
				// FOR UPDATE (including any snapshot refresh), in this transaction
				// and on every retry, before consuming even one successor ID.
				if fenced {
					if err := checkAllocationEpoch(ctx, te, tableID, view.epoch); err != nil {
						return err
					}
				}
				next, err = plan(current, step)
				if err != nil {
					if independent && !txnOp.Txn().IsPessimistic() &&
						!txnOp.Txn().IsRCIsolation() && opts.MinCommittedTS().IsEmpty() {
						recheck = &planRecheckError{err}
						return recheck
					}
					return err
				}
				// A pessimistic locking read validates the physical generation.
				// An independent optimistic read may see a deleted counter in
				// its stale snapshot. Write even a satisfied minimum so the
				// TN validates it against concurrent changes at commit.
				if next == current && (!independent || txnOp.Txn().IsPessimistic()) {
					ok = true
					return nil
				}
				sql := fmt.Sprintf(`update %s set offset = %d
				where table_id = %d and col_name = '%s' and offset = %d`,
					incrTableName,
					next,
					tableID,
					sqlquote.EscapeString(colName),
					current)
				res, err = te.Exec(sql, executor.StatementOption{}.WithDisableLog())
				if err != nil {
					return err
				}

				affected := res.AffectedRows
				res.Close()
				if affected == 1 {
					ok = true
				} else {
					if err := ctx.Err(); err != nil {
						return err
					}
					// A conditional update which matched no row cannot
					// establish that the counter still exists. Retry the
					// read without waiting for trace flush or remote lock
					// diagnostics.
					if retryCnt == 0 {
						return moerr.NewTxnNeedRetryWithDefChanged(ctx)
					}
					retryCnt--
					retry = true
					return moerr.NewTxnNeedRetryNoCtx()
				}
				return nil
			},
			opts)
		if err != nil {
			committed, durable := errors.AsType[*executor.CommitVisibilityError](err)
			if ok && !opts.HasExistsTxn() && durable && !committed.CommitTS.IsEmpty() {
				from, to := getNextRange(current, next, int(step))
				grant := pendingAllocation{CommitVisibilityError: committed, from: from, to: to, wait: s.waitLogtail}
				// The caller may have canceled during the executor's wait.
				// Retry only visibility, even if the original error is retryable.
				if err := grant.await(context.WithoutCancel(ctx)); err != nil {
					return 0, 0, timestamp.Timestamp{}, err
				}
				return from, to, committed.CommitTS, nil
			}
			// An exact plan failure confirms a clean rollback before any
			// write could validate the stale snapshot. Other retryable
			// errors also require a new transaction.
			if (recheck != nil && err == recheck) ||
				(retry && moerr.IsMoErrCode(err, moerr.ErrTxnNeedRetry)) ||
				(txnOp != nil && !txnOp.Txn().IsPessimistic() &&
					moerr.IsMoErrCode(err, moerr.ErrTxnWWConflict)) {
				if err := ctx.Err(); err != nil {
					return 0, 0, timestamp.Timestamp{}, err
				}
				if independent && txnOp != nil && !txnOp.Txn().IsPessimistic() {
					// A new transaction may otherwise select the same
					// lagging CN snapshot after a conflict or plan error.
					now, _ := runtime.ServiceRuntime(s.ls.GetConfig().ServiceID).Clock().Now()
					opts = opts.WithMinCommittedTS(now)
				}
				continue
			}

			return 0, 0, timestamp.Timestamp{}, err
		}
		if ok {
			break
		}
	}

	from, to := getNextRange(current, next, int(step))
	commitTs := txnOp.GetOverview().Meta.CommitTS
	// Fix: When the transaction has not committed yet (e.g., during CREATE TABLE),
	// CommitTS is zero. Use SnapshotTS as a fallback to avoid setting lastAllocateAt to zero,
	// which would cause PrimaryKeysMayBeUpserted to scan an excessively large time range.
	if commitTs.IsEmpty() {
		snapshotTs := txnOp.SnapshotTS()
		getLogger(s.ls.GetConfig().ServiceID).Debug("auto-increment allocate: CommitTS is empty, using SnapshotTS as fallback",
			zap.Uint64("table-id", tableID),
			zap.String("col-name", colName),
			zap.Uint64("from", from),
			zap.Uint64("to", to),
			zap.String("snapshot-ts", snapshotTs.DebugString()))
		commitTs = snapshotTs
	}
	return from, to, commitTs, nil
}

func checkAllocationEpoch(ctx context.Context, te executor.TxnExecutor, tableID uint64, expected uint32) error {
	res, err := te.Exec(fmt.Sprintf("select extra_info from mo_tables where rel_id = %d", tableID),
		executor.StatementOption{}.WithDisableLog())
	if err != nil {
		return err
	}
	defer res.Close()
	var extra api.SchemaExtra
	var found bool
	res.ReadRows(func(n int, cols []*vector.Vector) bool {
		if n == 0 {
			return true
		}
		if found || n != 1 || cols[0].IsNull(0) {
			err = moerr.NewTxnNeedRetryWithDefChanged(ctx)
			return false
		}
		found = true
		err = extra.Unmarshal(cols[0].GetBytesAt(0))
		return err == nil
	})
	if err != nil {
		return err
	}
	if !found || extra.AutoIncrEpoch != expected {
		return moerr.NewTxnNeedRetryWithDefChanged(ctx)
	}
	return nil
}

func readSingleOffsetStep(res executor.Result) (current, step uint64, rows int) {
	res.ReadRows(func(batchRows int, cols []*vector.Vector) bool {
		if batchRows == 0 {
			return true
		}
		offsets := executor.GetFixedRows[uint64](cols[0])
		steps := executor.GetFixedRows[uint64](cols[1])
		if rows == 0 {
			current = offsets[0]
			step = steps[0]
		}
		rows += batchRows
		return rows < 2
	})
	return
}

func (s *sqlStore) UpdateMinValue(
	ctx context.Context,
	tableID uint64,
	col string,
	minValue uint64,
	txnOp client.TxnOperator) error {
	// Use the same physical-row lock and transaction retry boundary as
	// reservations. A deleted row is distinguishable from an already
	// satisfied minimum, even when another CN performs the deletion.
	_, _, _, err := s.allocate(ctx, tableID, col, func(current, _ uint64) (uint64, error) {
		return max(current, minValue), nil
	}, txnOp)
	return err
}

func (s *sqlStore) SetOffset(
	ctx context.Context,
	tableID uint64,
	colName string,
	offset uint64,
	txnOp client.TxnOperator,
) error {
	opts := executor.Options{}.
		WithDatabase(database).
		WithTxn(txnOp)
	if txnOp == nil {
		opts = opts.
			WithWaitCommittedLogApplied().
			WithEnableTrace().
			WithDisableWaitPaused().
			WithStatementOption(executor.StatementOption{}.WithDisableLog())
	} else {
		opts = opts.WithDisableIncrStatement()
	}
	res, err := s.exec.Exec(
		ctx,
		fmt.Sprintf(
			"update %s set offset = %d where table_id = %d and col_name = '%s' and offset < %d",
			incrTableName, offset, tableID, sqlquote.EscapeString(colName), offset,
		),
		opts,
	)
	if err != nil {
		return err
	}
	defer res.Close()
	return nil
}

// ForceSetOffset sets the offset of an auto-increment column to any value,
// bypassing the monotonic guard. Only called from service.SetOffset during
// ALTER TABLE AUTO_INCREMENT, which holds an exclusive DDL lock.
func (s *sqlStore) ForceSetOffset(
	ctx context.Context,
	tableID uint64,
	colName string,
	offset uint64,
	txnOp client.TxnOperator,
) error {
	opts := executor.Options{}.
		WithDatabase(database).
		WithTxn(txnOp)
	if txnOp == nil {
		opts = opts.
			WithWaitCommittedLogApplied().
			WithEnableTrace().
			WithDisableWaitPaused().
			WithStatementOption(executor.StatementOption{}.WithDisableLog())
	} else {
		opts = opts.WithDisableIncrStatement()
	}
	res, err := s.exec.Exec(
		ctx,
		fmt.Sprintf(
			`update %s set offset = %d where table_id = %d and (
				col_index in (select attnum - 1 from mo_columns where att_relname_id = %d and lower(attname) = '%s' and att_is_auto_increment = 1)
				or (col_name = '%s' and col_index not in (select attnum - 1 from mo_columns where att_relname_id = %d and att_is_auto_increment = 1)))`,
			incrTableName, offset, tableID, tableID, sqlquote.EscapeString(colName), sqlquote.EscapeString(colName), tableID,
		),
		opts,
	)
	if err != nil {
		return err
	}
	if res.AffectedRows != 1 {
		res.Close()
		return moerr.NewInternalErrorf(ctx, "incrservice: AUTO_INCREMENT column %s not found for table %d", colName, tableID)
	}
	res.Close()
	return nil
}

// RenameColumn keeps the durable allocator identity tied to col_index. A
// column name is mutable under INSTANT RENAME, while table_id and col_index
// remain the physical slot used by the allocator and COPY lineage.
func (s *sqlStore) RenameColumn(
	ctx context.Context,
	tableID uint64,
	oldName, newName string,
	colIndex int,
	txnOp client.TxnOperator) error {
	op := renameColumnOp{oldName: sqlcompat.ToLower(oldName), newName: sqlcompat.ToLower(newName), colIndex: colIndex}
	opts := executor.Options{}.
		WithDatabase(database).
		WithTxn(txnOp)
	if txnOp == nil {
		opts = opts.WithWaitCommittedLogApplied().WithEnableTrace().WithDisableWaitPaused()
	} else {
		opts = opts.WithDisableIncrStatement()
	}
	return s.exec.ExecTxn(ctx, func(te executor.TxnExecutor) error {
		res, err := te.Exec(fmt.Sprintf(`select col_name, col_index, lower(c.attname)
			from %s left join mo_columns c on c.att_relname_id = %d and c.attnum = col_index + 1 and c.att_is_auto_increment = 1
			where table_id = %d order by col_index`, incrTableName, tableID, tableID),
			executor.StatementOption{}.WithDisableLog())
		if err != nil {
			return err
		}
		var cols []AutoColumn
		res.ReadRows(func(rows int, vecs []*vector.Vector) bool {
			if rows == 0 {
				return true
			}
			names := executor.GetStringRows(vecs[0])
			indexes := executor.GetFixedRows[int32](vecs[1])
			for i := 0; i < rows; i++ {
				col := AutoColumn{ColName: names[i], ColIndex: int(indexes[i])}
				if !vecs[2].IsNull(uint64(i)) {
					col.catalogName = vecs[2].GetStringAt(i)
				}
				cols = append(cols, col)
			}
			return true
		})
		res.Close()
		targets := append([]AutoColumn(nil), cols...)
		if !op.resolveKeys(targets, false) {
			return moerr.NewInternalErrorf(ctx, "allocator rename missed table %d column slot %d or has conflicting keys", tableID, colIndex)
		}
		return writeRenamedColumnKeys(ctx, te, tableID, cols, targets)
	}, opts)
}

// Write unoccupied destinations first. A cycle needs one temporary key,
// chosen outside the complete old and final key sets, in the same transaction.
func writeRenamedColumnKeys(ctx context.Context, te executor.TxnExecutor, tableID uint64, cols, targets []AutoColumn) error {
	occupied := make(map[string]int, len(cols))
	final := make(map[string]struct{}, len(cols))
	remaining := 0
	for i, col := range cols {
		occupied[sqlcompat.ToLower(col.ColName)] = i
		final[sqlcompat.ToLower(targets[i].ColName)] = struct{}{}
		if col.ColName != targets[i].ColName {
			remaining++
		}
	}
	move := func(i int, name string) error {
		res, err := te.Exec(fmt.Sprintf(
			"update %s set col_name = '%s' where table_id = %d and col_index = %d",
			incrTableName, sqlquote.EscapeString(name), tableID, cols[i].ColIndex),
			executor.StatementOption{}.WithDisableLog())
		if err != nil {
			return err
		}
		affected := res.AffectedRows
		res.Close()
		if affected != 1 {
			return moerr.NewInternalErrorf(ctx, "allocator rename missed table %d column slot %d", tableID, cols[i].ColIndex)
		}
		delete(occupied, sqlcompat.ToLower(cols[i].ColName))
		occupied[sqlcompat.ToLower(name)] = i
		cols[i].ColName = name
		return nil
	}
	for remaining > 0 {
		progress, blocked := false, -1
		for i, col := range cols {
			name := targets[i].ColName
			if col.ColName == name {
				continue
			}
			if owner, exists := occupied[sqlcompat.ToLower(name)]; exists && owner != i {
				blocked = i
				continue
			}
			if err := move(i, name); err != nil {
				return err
			}
			remaining--
			progress = true
		}
		if !progress {
			for n := 0; ; n++ {
				name := fmt.Sprintf("__mo_incr_rename_%d", n)
				_, used := occupied[name]
				_, reserved := final[name]
				if !used && !reserved {
					if err := move(blocked, name); err != nil {
						return err
					}
					break
				}
			}
		}
	}
	return nil
}

// Counter reservations commit independently. In particular an SI DDL
// snapshot can already be older than its own transaction's last reservation.
func (s *sqlStore) recordDelete(ctx context.Context, dc deleteCtx, txnOp client.TxnOperator) error {
	stmt := fmt.Sprintf("insert into mo_catalog.%s (table_id, account_id) values (%d, %d)", catalog.MOAutoIncrGC, dc.tableID, dc.accountID)
	opts := executor.Options{}.WithTxn(txnOp).WithDisableIncrStatement().WithAccountID(catalog.System_Account)
	res, err := s.exec.Exec(ctx, stmt, opts)
	res.Close()
	return err
}

func (s *sqlStore) pendingDeletes(ctx context.Context, before uint64) ([]deleteCtx, error) {
	var filter string
	if before != 0 {
		filter = fmt.Sprintf(" where table_id < %d", before)
	}
	stmt := fmt.Sprintf("select table_id, account_id from mo_catalog.%s%s order by table_id desc limit %d", catalog.MOAutoIncrGC, filter, deletePageSize)
	opts := executor.Options{}.WithAccountID(catalog.System_Account).WithDisableWaitPaused().
		WithStatementOption(executor.StatementOption{}.WithDisableLog())
	res, err := s.exec.Exec(ctx, stmt, opts)
	if err != nil {
		return nil, err
	}
	defer res.Close()
	var pending []deleteCtx
	res.ReadRows(func(rows int, cols []*vector.Vector) bool {
		if rows == 0 {
			return true
		}
		ids := executor.GetFixedRows[uint64](cols[0])
		tenants := executor.GetFixedRows[uint32](cols[1])
		for i := range rows {
			pending = append(pending, deleteCtx{tableID: ids[i], accountID: tenants[i]})
		}
		return true
	})
	return pending, nil
}

func (s *sqlStore) Delete(ctx context.Context, tableID uint64, commitTS timestamp.Timestamp) (timestamp.Timestamp, error) {
	if err := ctx.Err(); err != nil {
		return commitTS, err
	}
	if commitTS.IsEmpty() {
		var err error
		commitTS, err = s.deleteRows(ctx, tableID)
		if err != nil || commitTS.IsEmpty() {
			return commitTS, err
		}
	}
	// The caller keeps the dropped table's cache guard until local visibility.
	// A failed wait must retain this commit timestamp so retries only wait.
	_, err := s.waitLogtail(ctx, commitTS)
	return commitTS, err
}

func (s *sqlStore) deleteRows(ctx context.Context, tableID uint64) (timestamp.Timestamp, error) {
	var empty timestamp.Timestamp
	tenantID, err := defines.GetAccountId(ctx)
	if err != nil {
		return empty, err
	}
	// Claim the retirement and delete its counters in one transaction.
	// If another CN finished first, a stale recovery page is harmless.
	claim := fmt.Sprintf("delete from mo_catalog.%s where table_id = %d and account_id = %d", catalog.MOAutoIncrGC, tableID, tenantID)
	var op client.TxnOperator
	var affected uint64
	opts := executor.Options{}.WithDatabase(database).WithAccountID(catalog.System_Account).WithEnableTrace().WithDisableWaitPaused()
	if tenantID != catalog.System_Account {
		ctx = defines.WithExactCatalogRows(ctx)
	}
	err = s.exec.ExecTxn(ctx, func(te executor.TxnExecutor) error {
		op = te.Txn()
		if tenantID != catalog.System_Account {
			// Take the same account key as DROP ACCOUNT, before either
			// the retirement or counter row. Other cleanups may share it.
			lock := fmt.Sprintf("select account_id from mo_catalog.mo_account where account_id = %d for share", tenantID)
			res, err := te.Exec(lock, executor.StatementOption{}.WithDisableLog())
			res.Close()
			if err != nil {
				return err
			}
		}
		res, err := te.Exec(claim, executor.StatementOption{})
		affected = res.AffectedRows
		res.Close()
		if err != nil || affected == 0 {
			return err
		}

		// DROP ACCOUNT removes both the tenant's counter table and its
		// outstanding retirements. Never infer a drop from a catalog miss.
		deleteSQL := fmt.Sprintf("delete from %s where table_id = %d", incrTableName, tableID)
		res, err = te.Exec(deleteSQL, executor.StatementOption{}.WithAccountID(tenantID))
		res.Close()
		return err
	}, opts.WithSQL(claim))
	if err != nil {
		return empty, err
	}
	commitTS := op.GetOverview().Meta.CommitTS
	if affected != 0 && commitTS.IsEmpty() {
		return empty, moerr.NewInvalidState(ctx, "auto-increment metadata delete committed without a timestamp")
	}
	return commitTS, nil
}

// autoColumnPolicyTableKey redirects only the table-metadata half of a reset
// read. TRUNCATE has already replaced the old mo_columns rows, but its allocator
// rows remain until Reset migrates them. The new physical table owns the
// columns.
type autoColumnPolicyTableKey struct{}

func (s *sqlStore) GetColumns(
	ctx context.Context,
	tableID uint64,
	txnOp client.TxnOperator) ([]AutoColumn, error) {
	policyTableID := tableID
	if replacement, ok := ctx.Value(autoColumnPolicyTableKey{}).(uint64); ok {
		policyTableID = replacement
	}
	// A column named __mo_fake_pk_col alone does not establish ownership: legacy
	// CREATE accepts a user-visible column with that name. Confirm, in this same
	// snapshot, a single hidden catalog column with that name -- only then is it
	// the allocator-owned internal fake primary key whose value must not surface
	// as LAST_INSERT_ID (#29903). RESET resolves ownership against the
	// replacement table, while still reading allocator offsets from the original.
	internalSQL := fmt.Sprintf(`(select count(*) = 1 and max(att_is_hidden) = 1 from mo_columns where att_relname_id = %d and attname = '%s')`,
		policyTableID, sqlquote.EscapeString(catalog.FakePrimaryKeyColName))
	// Read allocation policy from the same catalog snapshot on every CN,
	// including cache rebuilds and resets. This avoids persisting a second
	// copy of the column type in the allocator metadata. Catalog attnum is
	// one-based (GenColumnsFromDefs); allocator col_index is zero-based.
	// ADD/DROP COLUMN use COPY and create new allocator rows. An INPLACE
	// rename retains the ordinal and durable key even for legacy rows.
	epochSQL := ""
	_, readEpoch := ctx.Value(readAllocatorEpochKey{}).(bool)
	if readEpoch {
		epochSQL = fmt.Sprintf(", (select extra_info from mo_tables where rel_id = %d)", tableID)
	}
	fetchSQL := fmt.Sprintf(`select col_name, col_index, offset, step, %s as fake_pk_hidden, c.atttyp, lower(c.attname)%s
		from %s left join mo_columns c on c.att_relname_id = %d and c.attnum = col_index + 1 and c.att_is_auto_increment = 1
		where table_id = %d order by col_index`,
		internalSQL,
		epochSQL,
		incrTableName,
		policyTableID,
		tableID)
	opts := executor.Options{}.
		WithDatabase(database).
		WithTxn(txnOp).
		WithStatementOption(executor.StatementOption{}.WithDisableLog())

	if txnOp != nil {
		opts = opts.WithDisableIncrStatement()
	} else {
		opts = opts.WithEnableTrace().WithDisableWaitPaused()
	}

	res, err := s.exec.Exec(ctx, fetchSQL, opts)
	if err != nil {
		return nil, err
	}
	defer res.Close()

	var colNames []string
	var indexes []int32
	var offsets []uint64
	var steps []uint64
	var onDemand []bool
	var catalogNames []string
	var epoch uint32
	var decodeErr error
	var internalFakePK bool
	var internalRead bool
	res.ReadRows(func(rows int, cols []*vector.Vector) bool {
		if rows == 0 {
			return true
		}
		if !internalRead {
			// fake_pk_hidden is constant across the result; read it once. An
			// unknown/null projection fails closed to "not internal" so it can
			// never suppress a user-visible column.
			if len(cols) > 4 && !cols[4].IsNull(0) {
				internalFakePK = executor.GetFixedRows[bool](cols[4])[0]
			}
			internalRead = true
		}
		colNames = append(colNames, executor.GetStringRows(cols[0])...)
		indexes = append(indexes, executor.GetFixedRows[int32](cols[1])...)
		offsets = append(offsets, executor.GetFixedRows[uint64](cols[2])...)
		steps = append(steps, executor.GetFixedRows[uint64](cols[3])...)
		for i := 0; i < rows; i++ {
			if readEpoch && !cols[7].IsNull(uint64(i)) {
				var extra api.SchemaExtra
				if decodeErr = extra.Unmarshal(cols[7].GetBytesAt(i)); decodeErr != nil {
					return false
				}
				epoch = extra.AutoIncrEpoch
			}
			var typ types.Type
			if cols[5].IsNull(uint64(i)) {
				// Preserve the legacy allocator policy when catalog metadata
				// is absent (e.g. an old generation).
				onDemand = append(onDemand, false)
				catalogNames = append(catalogNames, "")
				continue
			}
			if decodeErr = typ.Unmarshal(cols[5].GetBytesAt(i)); decodeErr != nil {
				return false
			}
			onDemand = append(onDemand, narrowAutoColumn(typ.Oid))
			catalogNames = append(catalogNames, cols[6].GetStringAt(i))
		}
		return true
	})

	if decodeErr != nil {
		return nil, decodeErr
	}
	cols := make([]AutoColumn, len(colNames))
	for idx, colName := range colNames {
		cols[idx] = AutoColumn{
			TableID:     tableID,
			ColName:     colName,
			ColIndex:    int(indexes[idx]),
			catalogName: catalogNames[idx],
			epoch:       epoch,
			Offset:      offsets[idx],
			Step:        steps[idx],
			isInternal:  colName == catalog.FakePrimaryKeyColName && internalFakePK,
			onDemand:    onDemand[idx],
		}
	}
	return cols, nil
}

func (s *sqlStore) Close() {

}
