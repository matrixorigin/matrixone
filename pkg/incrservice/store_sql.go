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
	"github.com/matrixorigin/matrixone/pkg/common/sqlquote"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/defines"
	"github.com/matrixorigin/matrixone/pkg/lockservice"
	"github.com/matrixorigin/matrixone/pkg/pb/api"
	"github.com/matrixorigin/matrixone/pkg/pb/timestamp"
	"github.com/matrixorigin/matrixone/pkg/txn/client"
	"github.com/matrixorigin/matrixone/pkg/txn/trace"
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
		sqlquote.EscapeString(c.ColName),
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
	var current, next, step uint64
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

	ctxDone := func() bool {
		select {
		case <-ctx.Done():
			return true
		default:
			return false
		}
	}
	retryCnt := 3
	for {
		retry := false
		ok := false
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
					accountID, err := defines.GetAccountId(ctx)
					if err != nil {
						return err
					}
					trace.GetService(s.ls.GetConfig().ServiceID).Sync()
					if ctxDone() {
						return ctx.Err()
					}

					fields := []zap.Field{zap.String("fetch-sql", fetchSQL),
						zap.Any("account", accountID),
						zap.Uint64("table", tableID),
						zap.String("col", colName),
						zap.Int("rows", rows),
						zap.Duration("cost", time.Since(start)),
						zap.Bool("ctx-done", ctxDone())}

					retry = true
					if retryCnt > 0 {
						retryCnt--
						getLogger(s.ls.GetConfig().ServiceID).Error("read incr record invalid", fields...)
						return moerr.NewTxnNeedRetryNoCtx()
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
				next = getNext(current, count, int(step))
				sql := fmt.Sprintf(`update %s set offset = %d
				where table_id = %d and col_name = '%s' and offset = %d`,
					incrTableName,
					next,
					tableID,
					sqlquote.EscapeString(colName),
					current)
				start = time.Now()
				res, err = te.Exec(sql, executor.StatementOption{}.WithDisableLog())
				if err != nil {
					return err
				}

				if res.AffectedRows == 1 {
					ok = true
				} else if ctxDone() {
					return ctx.Err()
				} else {
					ctx2, cancel := context.WithTimeoutCause(context.Background(), time.Second*30, moerr.CauseAllocate)
					defer cancel()
					ok, err := s.ls.IsOrphanTxn(ctx2, txnOp.Txn().ID)
					if ok || err != nil {
						retry = true
						return moerr.AttachCause(ctx2, moerr.NewTxnNeedRetryNoCtx())
					}

					accountID, err := defines.GetAccountId(ctx)
					if err != nil {
						return err
					}
					trace.GetService(s.ls.GetConfig().ServiceID).Sync()
					getLogger(s.ls.GetConfig().ServiceID).Error("pre lock released by lock table changed",
						zap.String("update-sql", sql),
						zap.Any("account", accountID),
						zap.Uint64("table", tableID),
						zap.String("col", colName),
						zap.Uint64("affected-rows", res.AffectedRows),
						zap.Duration("cost", time.Since(start)),
						zap.Bool("ctx-done", ctxDone()))
					retry = true
					return moerr.NewTxnNeedRetryNoCtx()
				}
				res.Close()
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
			// retry ww conflict if the txn is not pessimistic
			if retry ||
				(txnOp != nil && !txnOp.Txn().IsPessimistic() &&
					moerr.IsMoErrCode(err, moerr.ErrTxnWWConflict)) {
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
	opts := executor.Options{}.
		WithDatabase(database).
		WithTxn(txnOp)

	// txnOp is nil means the auto increment metadata is already insert into catalog.MOAutoIncrTable and committed.
	// So updateMinValue will use a new txn to update the min value. To avoid w-w conflict, we need to wait this
	// committed log tail applied to ensure subsequence txn must get a snapshot ts which is large than this commit.
	if txnOp == nil {
		opts = opts.
			WithWaitCommittedLogApplied().
			WithEnableTrace().
			WithDisableWaitPaused().
			WithStatementOption(executor.StatementOption{}.WithDisableLog())
	} else {
		opts = opts.WithDisableIncrStatement()
	}
	updateSQL := fmt.Sprintf("update %s set offset = %d where table_id = %d and col_name = '%s' and offset < %d",
		incrTableName, minValue, tableID, sqlquote.EscapeString(col), minValue)
	if view, fenced := ctx.Value(autoIncrementEpochKey{}).(autoIncrementEpoch); fenced && txnOp == nil {
		return s.exec.ExecTxn(ctx, func(te executor.TxnExecutor) error {
			// The reset holds this same row lock until its catalog epoch is
			// committed. Read the epoch after locking, including refreshes.
			lockSQL := fmt.Sprintf("select offset from %s where table_id = %d and col_name = '%s' for update",
				incrTableName, tableID, sqlquote.EscapeString(col))
			res, err := te.Exec(lockSQL, executor.StatementOption{}.WithDisableLog())
			if err != nil {
				return err
			}
			res.Close()
			if err := checkAllocationEpoch(ctx, te, tableID, view.epoch); err != nil {
				return err
			}
			res, err = te.Exec(updateSQL, executor.StatementOption{}.WithDisableLog())
			if err == nil {
				res.Close()
			}
			return err
		}, opts)
	}
	res, err := s.exec.Exec(ctx, updateSQL, opts)
	if err != nil {
		return err
	}
	defer res.Close()
	return nil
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
			"update %s set offset = %d where table_id = %d and col_name = '%s'",
			incrTableName, offset, tableID, sqlquote.EscapeString(colName),
		),
		opts,
	)
	if err != nil {
		return err
	}
	defer res.Close()
	return nil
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
	opts := executor.Options{}.
		WithDatabase(database).
		WithEnableTrace().
		WithDisableWaitPaused()
	sql := fmt.Sprintf("select account_name from mo_catalog.mo_account where account_id = %d", tenantID)
	res, err := s.exec.Exec(defines.AttachAccountId(ctx, catalog.System_Account), sql,
		opts.WithStatementOption(executor.StatementOption{}.WithDisableLog()))
	if err != nil {
		return empty, err
	}
	var exists bool
	res.ReadRows(func(rows int, _ []*vector.Vector) bool {
		exists = rows > 0
		return !exists
	})
	res.Close()
	if !exists {
		return empty, nil
	}
	deleteSQL := fmt.Sprintf("delete from %s where table_id = %d", incrTableName, tableID)
	var op client.TxnOperator
	var affected uint64
	err = s.exec.ExecTxn(ctx, func(te executor.TxnExecutor) error {
		op = te.Txn()
		res, err := te.Exec(deleteSQL, executor.StatementOption{})
		affected = res.AffectedRows
		res.Close()
		return err
	}, opts.WithSQL(deleteSQL))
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
	fetchSQL := fmt.Sprintf(`select col_name, col_index, offset, step, %s as fake_pk_hidden from %s where table_id = %d order by col_index`,
		internalSQL,
		incrTableName,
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
		return true
	})

	cols := make([]AutoColumn, len(colNames))
	for idx, colName := range colNames {
		cols[idx] = AutoColumn{
			TableID:    tableID,
			ColName:    colName,
			ColIndex:   int(indexes[idx]),
			Offset:     offsets[idx],
			Step:       steps[idx],
			isInternal: colName == catalog.FakePrimaryKeyColName && internalFakePK,
		}
	}
	return cols, nil
}

func (s *sqlStore) Close() {

}
