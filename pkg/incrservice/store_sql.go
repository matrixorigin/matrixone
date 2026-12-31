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
	"fmt"
	"sync"
	"time"

	"go.uber.org/zap"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/sqlquote"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/defines"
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
		sqlquote.EscapeString(c.ColName),
		c.ColIndex,
		c.Offset,
		c.Step)
}

type logtailReadBarrier func(context.Context) (timestamp.Timestamp, error)

type autoIDObservationScopeKey struct{}

type autoIDObservationScope struct {
	once     sync.Once
	frontier timestamp.Timestamp
	err      error
}

// WithAutoIDObservationScope lets one vectorized metadata expression share a
// visibility frontier. Allocator values are never cached: each table still
// performs its own point read at or after that frontier.
func WithAutoIDObservationScope(ctx context.Context) context.Context {
	return context.WithValue(ctx, autoIDObservationScopeKey{}, &autoIDObservationScope{})
}

func acquireAutoIDObservationFrontier(ctx context.Context, acquire logtailReadBarrier) (timestamp.Timestamp, error) {
	if scope, ok := ctx.Value(autoIDObservationScopeKey{}).(*autoIDObservationScope); ok {
		scope.once.Do(func() { scope.frontier, scope.err = acquire(ctx) })
		return scope.frontier, scope.err
	}
	return acquire(ctx)
}

type sqlStore struct {
	ls                      lockservice.LockService
	exec                    executor.SQLExecutor
	acquireLogtailReadFence logtailReadBarrier
}

func NewSQLStore(
	exec executor.SQLExecutor,
	ls lockservice.LockService,
	acquireLogtailReadFence func(context.Context) (timestamp.Timestamp, error),
) (IncrValueStore, error) {
	if acquireLogtailReadFence == nil {
		return nil, moerr.NewInternalErrorNoCtx("AUTO_INCREMENT store requires a logtail read barrier")
	}
	return &sqlStore{
		exec:                    exec,
		ls:                      ls,
		acquireLogtailReadFence: acquireLogtailReadFence,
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
		opts = opts.WithDisableWaitPaused()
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
	return s.AllocatePlanned(ctx, tableID, colName, func(current, step uint64) (uint64, error) {
		return getNext(current, count, step), nil
	}, txnOp)
}

func (s *sqlStore) AllocatePlanned(
	ctx context.Context,
	tableID uint64,
	colName string,
	plan offsetPlan,
	txnOp client.TxnOperator,
) (uint64, uint64, timestamp.Timestamp, error) {
	var current, next, step uint64
	ok := false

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
		opts = opts.WithDisableWaitPaused()
	}

	ctxDone := func() bool {
		select {
		case <-ctx.Done():
			return true
		default:
			return false
		}
	}
	retry := false
	retryCnt := 3
	for {
		retry = false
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

				next, err = plan(current, step)
				if err != nil {
					return err
				}
				if next < current {
					return moerr.NewInternalError(ctx, "AUTO_INCREMENT allocation plan moved the offset backwards")
				}
				if next == current {
					// No reservation advanced the locked offset.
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

	from, to := getNextRange(current, next, step)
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
			WithDisableWaitPaused().
			WithStatementOption(executor.StatementOption{}.WithDisableLog())
	} else {
		opts = opts.WithDisableIncrStatement()
	}
	res, err := s.exec.Exec(
		ctx,
		fmt.Sprintf("update %s set offset = %d where table_id = %d and col_name = '%s' and offset < %d",
			incrTableName,
			minValue,
			tableID,
			sqlquote.EscapeString(col),
			minValue),
		opts)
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

// ForceSetOffset resets the allocator row at colIndex while preserving its
// storage name. The caller holds the exclusive DDL lock.
func (s *sqlStore) ForceSetOffset(
	ctx context.Context,
	tableID uint64,
	colIndex int,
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
			WithDisableWaitPaused().
			WithStatementOption(executor.StatementOption{}.WithDisableLog())
	} else {
		opts = opts.WithDisableIncrStatement()
	}
	currentRes, err := s.exec.Exec(
		ctx,
		fmt.Sprintf(
			"select offset from %s where table_id = %d and col_index = %d for update",
			incrTableName, tableID, colIndex,
		),
		opts,
	)
	if err != nil {
		return err
	}
	var currentOffsets []uint64
	currentRes.ReadRows(func(_ int, cols []*vector.Vector) bool {
		currentOffsets = append(currentOffsets, executor.GetFixedRows[uint64](cols[0])...)
		return true
	})
	currentRes.Close()
	if len(currentOffsets) != 1 {
		return moerr.NewInternalErrorf(
			ctx,
			"incrservice: expected one auto-increment column at index %d for table %d, found %d rows for %q",
			colIndex,
			tableID,
			len(currentOffsets),
			colName,
		)
	}
	res, err := s.exec.Exec(
		ctx,
		fmt.Sprintf(
			"update %s set offset = %d where table_id = %d and col_index = %d",
			incrTableName, offset, tableID, colIndex,
		),
		opts,
	)
	if err != nil {
		return err
	}
	defer res.Close()
	if res.AffectedRows != 1 && !(res.AffectedRows == 0 && currentOffsets[0] == offset) {
		return moerr.NewInternalErrorf(
			ctx,
			"incrservice: expected to reset one auto-increment column at index %d for table %d, updated %d rows",
			colIndex,
			tableID,
			res.AffectedRows,
		)
	}
	return nil
}

func (s *sqlStore) Delete(ctx context.Context, tableID uint64) error {
	// This is lazy GC for a dropped table whose globally allocated ID is not
	// reused. Commit durability is sufficient: no later operation depends on
	// this CN observing the deletion immediately. In particular, do not wait
	// for committed logtail visibility here, because service shutdown cancels
	// and joins this worker and that wait does not observe the worker context.
	opts := executor.Options{}.
		WithDatabase(database).
		WithDisableWaitPaused().
		WithStatementOption(executor.StatementOption{}.WithDisableLog())

	return s.exec.ExecTxn(ctx,
		func(txn executor.TxnExecutor) error {
			var tenantId uint32
			tenantId, err := defines.GetAccountId(ctx)
			if err != nil {
				return err
			}

			sql := fmt.Sprintf("select account_name from mo_catalog.mo_account where account_id = %d", tenantId)
			newCtx := defines.AttachAccountId(ctx, catalog.System_Account)
			res, err := s.exec.Exec(newCtx, sql, opts)
			if err != nil {
				return err
			}
			var rowCount int
			res.ReadRows(func(rows int, cols []*vector.Vector) bool {
				rowCount += rows
				return true
			})
			res.Close()
			if rowCount == 0 {
				return nil
			}
			res, err = s.exec.Exec(
				ctx,
				fmt.Sprintf("delete from %s where table_id = %d",
					incrTableName, tableID),
				opts.WithStatementOption(executor.StatementOption{}))
			res.Close()
			return err
		},
		opts)
}

// autoColumnPolicyTableKey redirects only the table-metadata half of a reset
// read. TRUNCATE has already replaced the old mo_tables row, but its allocator
// rows remain until Reset migrates them. The new physical table owns the policy.
type autoColumnPolicyTableKey struct{}

type autoColumnKnownPolicyKey struct{}

type autoColumnKnownPolicy struct {
	tableID uint64
	size    uint64
}

// WithAutoIDCachePolicy carries policy from a resolved table definition or an
// existing cache owner. Binding the hint to a physical table ID prevents reuse
// after a table-ID refresh or for a different table in the same context.
// Callers without authoritative metadata must leave the context unchanged.
func WithAutoIDCachePolicy(ctx context.Context, tableID, size uint64) context.Context {
	return context.WithValue(ctx, autoColumnKnownPolicyKey{}, autoColumnKnownPolicy{tableID: tableID, size: size})
}

func (s *sqlStore) GetColumns(
	ctx context.Context,
	tableID uint64,
	txnOp client.TxnOperator) ([]AutoColumn, error) {
	policyTableID := tableID
	if replacement, ok := ctx.Value(autoColumnPolicyTableKey{}).(uint64); ok {
		policyTableID = replacement
	}
	// A resolved definition or existing cache owner supplies immutable policy.
	// Other cold loads discover it in the same SQL snapshot as fresh offsets.
	knownPolicy, hasKnownPolicy := ctx.Value(autoColumnKnownPolicyKey{}).(autoColumnKnownPolicy)
	hasKnownPolicy = hasKnownPolicy && knownPolicy.tableID == policyTableID
	policySQL := fmt.Sprintf("(select extra_info from mo_tables where rel_id = %d)", policyTableID)
	if hasKnownPolicy {
		policySQL = "''"
	}
	// Name alone does not establish ownership: legacy CREATE accepts a visible
	// column with the fake-PK name. Confirm a single hidden catalog column in
	// this same snapshot. RESET resolves ownership against the replacement
	// schema, while still reading allocator offsets from the original table.
	internalSQL := fmt.Sprintf(`(select count(*) = 1 and max(att_is_hidden) = 1
		from mo_columns where att_relname_id = %d and attname = '%s')`,
		policyTableID, sqlquote.EscapeString(catalog.FakePrimaryKeyColName))
	// The replacement schema, when present, owns the allocator type policy.
	// Resolve the type in the same cold-load snapshot as the allocator offset.
	fetchSQL := fmt.Sprintf(`select col_name, col_index, offset, step,
		%s as table_extra, %s as fake_pk_hidden, c.atttyp
		from %s left join mo_columns c on c.att_relname_id = %d and c.attnum = col_index + 1 and c.att_is_auto_increment = 1 and c.att_is_hidden = 0
		where table_id = %d order by col_index`,
		policySQL, internalSQL, incrTableName, policyTableID, tableID)
	res, err := s.exec.Exec(ctx, fetchSQL, autoColumnReadOptions(txnOp))
	if err != nil {
		return nil, err
	}
	defer res.Close()

	var colNames []string
	var indexes []int32
	var offsets []uint64
	var steps []uint64
	var narrow []bool
	var extra api.SchemaExtra
	var metadataRead bool
	var metadataErr error
	var internalFakePK bool
	res.ReadRows(func(rows int, cols []*vector.Vector) bool {
		if rows == 0 {
			return true
		}
		if !metadataRead {
			if cols[4].IsNull(0) {
				metadataErr = moerr.NewNoSuchTableNoCtx("", fmt.Sprintf("%d", tableID))
				return false
			}
			if metadataErr = extra.Unmarshal(cols[4].GetBytesAt(0)); metadataErr != nil {
				return false
			}
			metadataRead = true
			// An unknown/missing ownership projection fails closed to the
			// existing policy; it cannot promote a visible user column.
			if len(cols) > 5 && !cols[5].IsNull(0) {
				internalFakePK = executor.GetFixedRows[bool](cols[5])[0]
			}
		}
		colNames = append(colNames, executor.GetStringRows(cols[0])...)
		indexes = append(indexes, executor.GetFixedRows[int32](cols[1])...)
		offsets = append(offsets, executor.GetFixedRows[uint64](cols[2])...)
		steps = append(steps, executor.GetFixedRows[uint64](cols[3])...)
		for i := 0; i < rows; i++ {
			// Legacy/missing type metadata keeps the existing policy.
			var typ types.Type
			if len(cols) > 6 && !cols[6].IsNull(uint64(i)) {
				if metadataErr = typ.Unmarshal(cols[6].GetBytesAt(i)); metadataErr != nil {
					return false
				}
			}
			narrow = append(narrow, narrowAutoColumn(typ.Oid))
		}
		return true
	})

	if metadataErr != nil {
		return nil, metadataErr
	}
	if hasKnownPolicy {
		extra.AutoIdCache = knownPolicy.size
	}
	if err := validateAutoIDCacheSize(ctx, extra.AutoIdCache); err != nil {
		return nil, err
	}
	cols := make([]AutoColumn, len(colNames))
	for idx, colName := range colNames {
		cols[idx] = AutoColumn{
			TableID:    tableID,
			ColName:    colName,
			ColIndex:   int(indexes[idx]),
			Offset:     offsets[idx],
			Step:       steps[idx],
			CacheSize:  extra.AutoIdCache,
			isInternal: colName == catalog.FakePrimaryKeyColName && internalFakePK,
			narrow:     narrow[idx],
		}
	}
	return cols, nil
}

func autoColumnReadOptions(txnOp client.TxnOperator) executor.Options {
	opts := executor.Options{}.
		WithDatabase(database).
		WithTxn(txnOp).
		WithStatementOption(executor.StatementOption{}.WithDisableLog())
	if txnOp != nil {
		return opts.WithDisableIncrStatement()
	}
	return opts.WithDisableWaitPaused()
}

// GetColumnValue uses the allocator's (table_id, col_name) key. Policy is
// already validated by the cache owner; every observation still reads fresh
// allocator state, including reservations made by another CN.
func (s *sqlStore) GetColumnValue(ctx context.Context, tableID uint64, colName string, txnOp client.TxnOperator) (uint64, uint64, error) {
	query := fmt.Sprintf("select offset, step from %s where table_id = %d and col_name = '%s'",
		incrTableName, tableID, sqlquote.EscapeString(colName))
	opts := autoColumnReadOptions(txnOp)
	if txnOp == nil {
		if s.acquireLogtailReadFence == nil {
			return 0, 0, moerr.NewInternalErrorNoCtx("AUTO_INCREMENT observation requires a logtail read barrier")
		}
		frontier, err := acquireAutoIDObservationFrontier(ctx, s.acquireLogtailReadFence)
		if err != nil {
			return 0, 0, err
		}
		opts = opts.WithMinCommittedTS(frontier)
	}
	res, err := s.exec.Exec(ctx, query, opts)
	if err != nil {
		return 0, 0, err
	}
	defer res.Close()
	var offset, step uint64
	var count int
	res.ReadRows(func(rows int, cols []*vector.Vector) bool {
		count += rows
		if rows > 0 {
			offset = executor.GetFixedRows[uint64](cols[0])[0]
			step = executor.GetFixedRows[uint64](cols[1])[0]
		}
		return true
	})
	if count != 1 {
		return 0, 0, moerr.NewInternalErrorf(ctx, "AUTO_INCREMENT column %q for table %d: expected one allocator row, got %d", colName, tableID, count)
	}
	return offset, step, nil
}

func (s *sqlStore) Close() {

}
