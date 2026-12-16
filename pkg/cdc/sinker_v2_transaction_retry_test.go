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

package cdc

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"fmt"
	"io"
	"maps"
	"math"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/DATA-DOG/go-sqlmock"
	gomysql "github.com/go-sql-driver/mysql"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	v2 "github.com/matrixorigin/matrixone/pkg/util/metric/v2"
	"github.com/matrixorigin/matrixone/pkg/vm/engine"
	mysql "github.com/matrixorigin/mysql"
	"github.com/stretchr/testify/require"
)

// Model the documented InnoDB error boundary: a usable physical session can
// lose its transaction without notifying database/sql.Tx. Only two keys are
// needed to distinguish complete replay from a successful B-only retry.
type abortedTarget struct {
	sync.Mutex
	active             bool
	pending, committed map[int]bool
	cause              error
	wholeRollback      bool
	failed             bool
	bCalls, commits    int
}

func (s *abortedTarget) rows() map[int]bool {
	s.Lock()
	defer s.Unlock()
	return maps.Clone(s.committed)
}

type abortedTargetConnector struct{ state *abortedTarget }

func (c abortedTargetConnector) Connect(context.Context) (driver.Conn, error) {
	return &abortedTargetConn{c.state}, nil
}
func (c abortedTargetConnector) Driver() driver.Driver { return abortedTargetDriver{} }

type abortedTargetDriver struct{}

func (abortedTargetDriver) Open(string) (driver.Conn, error) { return nil, driver.ErrSkip }

type abortedTargetConn struct{ state *abortedTarget }

func (*abortedTargetConn) Prepare(string) (driver.Stmt, error)      { return nil, driver.ErrSkip }
func (*abortedTargetConn) Close() error                             { return nil }
func (*abortedTargetConn) CheckNamedValue(*driver.NamedValue) error { return nil }
func (c *abortedTargetConn) Begin() (driver.Tx, error) {
	s := c.state
	s.Lock()
	defer s.Unlock()
	s.active = true
	s.pending = maps.Clone(s.committed)
	return abortedTargetTx{s}, nil
}
func (c *abortedTargetConn) ExecContext(_ context.Context, _ string, args []driver.NamedValue) (driver.Result, error) {
	s := c.state
	s.Lock()
	defer s.Unlock()
	q := string(args[0].Value.([]byte))
	if strings.Contains(q, "VALUES (2)") {
		s.bCalls++
		if !s.failed {
			s.failed = true
			if s.wholeRollback {
				s.active = false
				s.pending = nil
			}
			return nil, s.cause
		}
	}
	rows := s.committed
	if s.active {
		rows = s.pending
	}
	if strings.Contains(q, "DELETE FROM") {
		delete(rows, 1)
	} else if strings.Contains(q, "VALUES (2)") {
		rows[2] = true
	} else {
		rows[1] = true
	}
	return driver.RowsAffected(1), nil
}

type abortedTargetTx struct{ state *abortedTarget }

func (x abortedTargetTx) Commit() error {
	s := x.state
	s.Lock()
	defer s.Unlock()
	s.commits++
	if s.active {
		s.committed = s.pending
	}
	s.active = false
	s.pending = nil
	return nil
}
func (x abortedTargetTx) Rollback() error {
	s := x.state
	s.Lock()
	defer s.Unlock()
	s.active = false
	s.pending = nil
	return nil
}

// signatureGuardTarget answers the REAL guarded identity and generation
// signature routines with known rows and records every SQL statement seen on
// the connection. The real mysqlSinker2 handleBegin runs against it, so the
// projection fence is observed at its true owner instead of an injected
// error: a disabled projection fence would let the mismatched signature
// pass, BeginTransaction would succeed and the negative assertions below
// would fail - the test is discriminating.
type signatureGuardTarget struct {
	mu           sync.Mutex
	identity     uint64
	sawIdentity  bool
	sawSignature bool
	signature    [][]driver.Value
	begins       int
	commits      int
	rollbacks    int
	exec         int
	unknownSQL   []string
}

type signatureGuardConnector struct{ state *signatureGuardTarget }

func (c signatureGuardConnector) Connect(context.Context) (driver.Conn, error) {
	return &signatureGuardConn{state: c.state}, nil
}
func (c signatureGuardConnector) Driver() driver.Driver { return signatureGuardDriver{} }

type signatureGuardDriver struct{}

func (signatureGuardDriver) Open(string) (driver.Conn, error) { return nil, driver.ErrSkip }

type signatureGuardConn struct{ state *signatureGuardTarget }

func (*signatureGuardConn) Prepare(string) (driver.Stmt, error)      { return nil, driver.ErrSkip }
func (*signatureGuardConn) Close() error                             { return nil }
func (*signatureGuardConn) CheckNamedValue(*driver.NamedValue) error { return nil }
func (c signatureGuardConn) Begin() (driver.Tx, error) {
	c.state.begins++
	return signatureGuardTx{state: c.state}, nil
}

func (c signatureGuardConn) QueryContext(_ context.Context, query string, _ []driver.NamedValue) (driver.Rows, error) {
	switch {
	case strings.Contains(query, "mo_cdc_target_identity"):
		c.state.mu.Lock()
		c.state.sawIdentity = true
		c.state.mu.Unlock()
		return &guardResultRows{cols: []string{"id"}, rows: [][]driver.Value{{c.state.identity}}}, nil
	case strings.Contains(query, "SHOW INDEX FROM"):
		return &guardResultRows{cols: []string{"Key_name", "Non_unique", "Seq_in_index", "Column_name", "Sub_part"}, rows: [][]driver.Value{{"PRIMARY", int64(0), int64(1), "id", nil}}}, nil
	case strings.Contains(query, "mo_cdc_target_generation_signature"):
		c.state.mu.Lock()
		c.state.sawSignature = true
		c.state.mu.Unlock()
		return &guardResultRows{cols: []string{"column_ordinal", "column_name", "generation_class", "not_null", "typed_digest"}, rows: c.state.signature}, nil
	}
	c.state.mu.Lock()
	c.state.unknownSQL = append(c.state.unknownSQL, query)
	c.state.mu.Unlock()
	return nil, fmt.Errorf("unexpected query: %s", query)
}

func (c signatureGuardConn) ExecContext(_ context.Context, query string, _ []driver.NamedValue) (driver.Result, error) {
	c.state.exec++
	return guardExecResult{}, nil
}

type signatureGuardTx struct{ state *signatureGuardTarget }

func (x signatureGuardTx) Commit() error {
	x.state.commits++
	return nil
}
func (x signatureGuardTx) Rollback() error {
	x.state.rollbacks++
	return nil
}

type guardExecResult struct{}

func (guardExecResult) LastInsertId() (int64, error) { return 0, nil }
func (guardExecResult) RowsAffected() (int64, error) { return 1, nil }

type guardResultRows struct {
	cols []string
	rows [][]driver.Value
	idx  int
}

func (r *guardResultRows) Columns() []string { return r.cols }
func (r *guardResultRows) Close() error      { return nil }
func (r *guardResultRows) Next(dest []driver.Value) error {
	if r.idx >= len(r.rows) {
		return io.EOF
	}
	copy(dest, r.rows[r.idx])
	r.idx++
	return nil
}

// TestSinkerGenerationFenceRejectedRangeIsNeverAckd drives the production
// TransactionManager against a real mysqlSinker2 whose handleBegin observes
// an actual mismatched generation signature on the sink transaction. The
// rejected interval must leave the watermark owner untouched: no DML SQL is
// executed, the sink transaction rolls back, COMMIT is never called and the
// tracked watermark stays at the prior fromTs. The positive control feeds
// the exact matching signature rows through the same real path and the
// watermark advances to toTs through a real commit.
func TestSinkerGenerationFenceRejectedRangeIsNeverAckd(t *testing.T) {
	ordinary := [][]driver.Value{
		{int64(0), "id", "O", int64(1), int64(7)},
		{int64(1), "v", "O", int64(1), int64(8)},
	}
	mismatched := [][]driver.Value{
		{int64(0), "id", "O", int64(1), int64(7)},
		{int64(1), "v", "S", int64(1), int64(9)},
	}

	run := func(rows [][]driver.Value, expectFence bool) *signatureGuardTarget {
		state := &signatureGuardTarget{identity: 42, signature: rows}
		db := sql.OpenDB(signatureGuardConnector{state})
		t.Cleanup(func() { require.NoError(t, db.Close()) })
		executor := &Executor{conn: db, retryTimes: 1, retryDuration: time.Minute}
		executor.initRetryPolicy()
		executor.retryPolicy.Backoff = nil
		def := &plan.TableDef{Cols: []*plan.ColDef{{Name: "id", Typ: plan.Type{Id: int32(types.T_int32)}}}, Pkey: &plan.PrimaryKeyDef{Names: []string{"id"}}, Name2ColIndex: map[string]int32{"id": 0}}
		builder, err := NewCDCStatementBuilder("sink", "t", def, 1024, false, omitGeneratedContractFor(def))
		require.NoError(t, err)
		ar := NewCdcActiveRoutine()
		dbTbl := &DbTableInfo{
			SourceDbName: "src", SourceTblName: "t",
			SinkDbName: "sink", SinkTblName: "t",
			TargetSinkType: CDCSinkType_MO,
			TargetIdentity: "mo:42",
			GenerationContract: &CDCTargetGenerationContract{
				Copy:                []bool{true, true},
				TargetClass:         []byte{CDCColumnOrdinary, CDCColumnOrdinary},
				TargetNames:         []string{"id", "v"},
				TargetDigest:        []uint64{7, 8},
				ProjectionSensitive: true,
				targetKeys:          &cdcTargetKeys{primary: []string{"id"}},
			},
		}
		sinker := NewMysqlSinker2(executor, 1, "task", dbTbl, nil, builder, ar)
		ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
		t.Cleanup(cancel)
		mp, err := mpool.NewMPool(t.Name(), 0, mpool.NoFixed)
		require.NoError(t, err)
		t.Cleanup(func() { mpool.DeleteMPool(mp) })
		done := make(chan struct{})
		go func() { defer close(done); sinker.Run(ctx, ar) }()
		t.Cleanup(func() { sinker.Close(); cancel(); <-done })
		updater := newMockWatermarkUpdater()
		tm := NewTransactionManager(sinker, updater, 1, "task", "src", "t")
		from, to := types.BuildTS(10, 0), types.BuildTS(20, 0)
		updater.watermarks[updater.keyString(tm.watermarkKey)] = from

		// The queue barrier may surface the fence at EITHER boundary the
		// real owner owns: the caller's early BEGIN drain (a root-sanctioned
		// legal outcome) or the first dispatch inside the batch's opened
		// transaction. Both paths must leave identical rejected-range
		// invariants: no DML SQL, no COMMIT, rollback, untouched watermark.
		beginErr := tm.BeginTransaction(ctx, from, to)
		if expectFence {
			fenceErr := beginErr
			if fenceErr == nil {
				sinker.sendCommand(NewInsertBatchCommand(buildBatch(t, mp, []int32{1}, to), mp, from, to))
				sinker.SendDummy()
				fenceErr = sinker.Error()
			}
			require.ErrorContains(t, fenceErr, "changed schema without being replaced",
				"the real guarded revalidation must fence the mismatched signature before any write")
			commitErr := tm.CommitTransaction(ctx)
			if commitErr != nil {
				require.ErrorContains(t, commitErr, "changed schema without being replaced",
					"a sticky fence never admits the rejected range to the watermark owner")
			}
			require.NoError(t, tm.EnsureCleanup(ctx))
			state.mu.Lock()
			commits, execs, rollbacks, begins, unknown := state.commits, state.exec, state.rollbacks, state.begins, append([]string(nil), state.unknownSQL...)
			state.mu.Unlock()
			require.Zero(t, commits, "a rejected range must never call COMMIT")
			require.Zero(t, execs, "a rejected range must execute no DML SQL")
			require.Empty(t, unknown, "only the guarded routines may be read")
			require.GreaterOrEqual(t, rollbacks, 1, "the fenced sink transaction must roll back")
			require.GreaterOrEqual(t, begins, 1)
			require.True(t, state.sawIdentity, "the real identity guard must observe the live table ID")
			require.True(t, state.sawSignature, "the real signature read must observe the drifted rows")
			require.False(t, updater.updateCalled, "the watermark owner must not be reached for the rejected toTs")
			require.Equal(t, from, updater.watermarks[updater.keyString(tm.watermarkKey)],
				"the tracked watermark must stay at the prior interval start")
			return state
		}

		require.NoError(t, beginErr, "the exact matching signature must pass the real guarded begin")
		sinker.sendCommand(NewInsertBatchCommand(buildBatch(t, mp, []int32{1}, to), mp, from, to))
		sinker.SendDummy()
		require.NoError(t, sinker.Error(), "the real DML path must succeed for a matching signature")
		require.NoError(t, tm.CommitTransaction(ctx))
		state.mu.Lock()
		commits, execs := state.commits, state.exec
		state.mu.Unlock()
		require.GreaterOrEqual(t, execs, 1, "the matching signature must reach real DML SQL")
		require.GreaterOrEqual(t, commits, 1, "a matching range commits through the real path")
		require.True(t, state.sawIdentity, "the matching control also observes the live identity read")
		require.True(t, state.sawSignature, "the matching control also observes the signature read")
		require.True(t, updater.updateCalled, "a matching range acks through the real watermark owner")
		require.Equal(t, to, updater.watermarks[updater.keyString(tm.watermarkKey)],
			"the watermark must advance to the committed interval")
		return state
	}

	run(mismatched, true)
	run(ordinary, false)
}

func TestMysqlSinkerTransactionErrorReplaysWholeRange(t *testing.T) {
	for _, backend := range []string{"production", "upstream"} {
		for _, fault := range []struct {
			name  string
			code  uint16
			whole bool
		}{
			{"deadlock", 1213, true}, {"MO deadlock", moerr.ErrDeadLockDetected, true},
			{"timeout statement rollback", 1205, false}, {"timeout transaction rollback", 1205, true},
		} {
			for _, mode := range []string{"snapshot", "incremental"} {
				t.Run(backend+"/"+fault.name+"/"+mode, func(t *testing.T) {
					var cause error = &mysql.MySQLError{Number: fault.code, Message: "controlled transaction failure"}
					if backend == "upstream" {
						cause = &gomysql.MySQLError{Number: fault.code, Message: "controlled transaction failure"}
					}
					state := &abortedTarget{committed: map[int]bool{}, cause: cause, wholeRollback: fault.whole}
					if mode == "incremental" {
						state.committed[1] = true
					}
					db := sql.OpenDB(abortedTargetConnector{state})
					t.Cleanup(func() { require.NoError(t, db.Close()) })
					executor := &Executor{conn: db, retryTimes: 1, retryDuration: time.Minute}
					executor.initRetryPolicy()
					executor.retryPolicy.Backoff = nil
					def := &plan.TableDef{Cols: []*plan.ColDef{{Name: "id", Typ: plan.Type{Id: int32(types.T_int32)}}}, Pkey: &plan.PrimaryKeyDef{Names: []string{"id"}}, Name2ColIndex: map[string]int32{"id": 0}}
					builder, err := NewCDCStatementBuilder("sink", "t", def, 1024, false, omitGeneratedContractFor(def))
					require.NoError(t, err)
					ar := NewCdcActiveRoutine()
					sinker := NewMysqlSinker2(executor, 1, "task", &DbTableInfo{SourceDbName: "src", SourceTblName: "t"}, nil, builder, ar)
					ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
					t.Cleanup(cancel)
					mp, err := mpool.NewMPool(t.Name(), 0, mpool.NoFixed)
					require.NoError(t, err)
					t.Cleanup(func() { mpool.DeleteMPool(mp) })
					done := make(chan struct{})
					go func() { defer close(done); sinker.Run(ctx, ar) }()
					t.Cleanup(func() { sinker.Close(); cancel(); <-done })
					updater := newMockWatermarkUpdater()
					tm := NewTransactionManager(sinker, updater, 1, "task", "src", "t")
					from, to := types.BuildTS(10, 0), types.BuildTS(20, 0)
					updater.watermarks[updater.keyString(tm.watermarkKey)] = from
					send := func() {
						if mode == "snapshot" {
							for _, id := range []int32{1, 2} {
								sinker.sendCommand(NewInsertBatchCommand(buildBatch(t, mp, []int32{id}, to), mp, from, to))
							}
						} else {
							insert, deleteBatch := NewAtomicBatch(mp), NewAtomicBatch(mp)
							packer := types.NewPacker()
							defer packer.Close()
							insert.Append(packer, buildBatch(t, mp, []int32{2}, to), 1, 0)
							deleteBatch.Append(packer, buildBatch(t, mp, []int32{1}, to), 1, 0)
							sinker.sendCommand(NewInsertDeleteBatchCommand(insert, deleteBatch, from, to))
						}
						sinker.SendDummy()
					}
					require.NoError(t, tm.BeginTransaction(ctx, from, to))
					send()
					require.ErrorIs(t, sinker.Error(), cause)
					require.True(t, (&TableChangeStream{}).determineRetryable(sinker.Error()), "normalization must preserve automatic recovery")
					require.ErrorIs(t, tm.CommitTransaction(ctx), cause)
					state.Lock()
					bCalls, commits := state.bCalls, state.commits
					state.Unlock()
					require.Equal(t, 1, bCalls)
					require.Zero(t, commits, "sticky sinker error must suppress COMMIT")
					require.False(t, updater.updateCalled)
					require.Equal(t, from, updater.watermarks[updater.keyString(tm.watermarkKey)])
					wantBefore := map[int]bool{}
					if mode == "incremental" {
						wantBefore[1] = true
					}
					require.Equal(t, wantBefore, state.rows())
					require.NoError(t, tm.EnsureCleanup(ctx))
					require.NoError(t, tm.BeginTransaction(ctx, from, to))
					send()
					require.NoError(t, tm.CommitTransaction(ctx))
					want := map[int]bool{2: true}
					if mode == "snapshot" {
						want[1] = true
					}
					require.Equal(t, want, state.rows())
					require.True(t, updater.updateCalled)
					require.Equal(t, to, updater.watermarks[updater.keyString(tm.watermarkKey)])
				})
			}
		}
	}
}

func TestExecutorTransactionalFailureAndStandaloneRetry(t *testing.T) {
	for _, tc := range []struct {
		name  string
		cause error
		retry bool
	}{
		{"success", nil, false},
		{"wire loss", &mysql.MySQLError{Number: 2013}, true}, {"EOF", io.EOF, true}, {"deadline", context.DeadlineExceeded, true},
		{"syntax", &mysql.MySQLError{Number: 1064}, false}, {"permission", &mysql.MySQLError{Number: 1045}, false},
		{"cancelled", context.Canceled, false}, {"owner lost", &OwnerFenceLostError{}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			db, mock, err := sqlmock.New()
			require.NoError(t, err)
			defer db.Close()
			e := &Executor{conn: db, retryTimes: 2, retryDuration: time.Minute}
			e.initRetryPolicy()
			e.retryPolicy.Backoff = nil
			mock.ExpectBegin()
			require.NoError(t, e.BeginTx(t.Context()))
			defer func() {
				mock.ExpectRollback()
				require.NoError(t, e.RollbackTx(context.Background()))
				require.NoError(t, mock.ExpectationsWereMet())
			}()
			wantErrors := float64(0)
			if tc.cause == nil {
				mock.ExpectExec("fakeSql").WillReturnResult(sqlmock.NewResult(0, 1))
			} else {
				mock.ExpectExec("fakeSql").WillReturnError(tc.cause)
				wantErrors = 1
			}
			before := readCounterValue(t, v2.CdcMysqlSinkErrorCounter)
			err = e.ExecSQL(t.Context(), nil, []byte("     INSERT INTO t VALUES (1)"), true)
			if tc.cause == nil {
				require.NoError(t, err)
			} else {
				require.ErrorIs(t, err, tc.cause)
			}
			require.Equal(t, wantErrors, readCounterValue(t, v2.CdcMysqlSinkErrorCounter)-before)
			s := &mysqlSinker2{}
			s.SetError(err)
			require.Equal(t, tc.retry, (&TableChangeStream{}).determineRetryable(s.Error()))
			if tc.retry || errors.Is(tc.cause, context.Canceled) || IsOwnerFenceLostError(tc.cause) {
				require.ErrorIs(t, s.Error(), tc.cause)
			}
		})
	}
	for _, tc := range []struct {
		name      string
		needRetry bool
		failures  int
	}{
		{"standalone success", true, 0},
		{"standalone retries", true, 1},
		{"standalone retries twice", true, 2},
		{"single attempt success", false, 0},
		{"single attempt failure", false, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			db, mock, err := sqlmock.New()
			require.NoError(t, err)
			defer db.Close()
			e := &Executor{conn: db, retryTimes: 2, retryDuration: time.Minute}
			e.initRetryPolicy()
			e.retryPolicy.Backoff = nil
			cause := &mysql.MySQLError{Number: 1213}
			for range tc.failures {
				mock.ExpectExec("fakeSql").WillReturnError(cause)
			}
			if tc.needRetry || tc.failures == 0 {
				mock.ExpectExec("fakeSql").WillReturnResult(sqlmock.NewResult(0, 1))
			}
			before := readCounterValue(t, v2.CdcMysqlSinkErrorCounter)
			err = e.ExecSQL(t.Context(), nil, []byte("     SELECT 1"), tc.needRetry)
			if tc.needRetry || tc.failures == 0 {
				require.NoError(t, err)
			} else {
				require.ErrorIs(t, err, cause)
			}
			require.Equal(t, float64(tc.failures), readCounterValue(t, v2.CdcMysqlSinkErrorCounter)-before)
			require.NoError(t, mock.ExpectationsWereMet())
		})
	}
	for _, control := range []string{"context", "pause", "cancel"} {
		t.Run("stopped/"+control, func(t *testing.T) {
			db, mock, err := sqlmock.New()
			require.NoError(t, err)
			defer db.Close()
			e := &Executor{conn: db}
			mock.ExpectBegin()
			require.NoError(t, e.BeginTx(t.Context()))
			defer func() {
				mock.ExpectRollback()
				require.NoError(t, e.RollbackTx(context.Background()))
				require.NoError(t, mock.ExpectationsWereMet())
			}()
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			ar := NewCdcActiveRoutine()
			switch control {
			case "context":
				cancel()
			case "pause":
				close(ar.Pause)
			case "cancel":
				close(ar.Cancel)
			}
			before := readCounterValue(t, v2.CdcMysqlSinkErrorCounter)
			require.Error(t, e.ExecSQL(ctx, ar, []byte("     SELECT 1"), true))
			require.Equal(t, before, readCounterValue(t, v2.CdcMysqlSinkErrorCounter))
		})
	}
}

func TestMysqlSinkerPreservesClassifiedErrorCauses(t *testing.T) {
	for _, cause := range []error{
		&mysql.MySQLError{Number: 1213}, &gomysql.MySQLError{Number: 1205},
		moerr.NewDeadLockDetectedNoCtx(),
		&mysql.MySQLError{Number: moerr.ErrDeadLockDetected}, &gomysql.MySQLError{Number: moerr.ErrDeadLockDetected},
		errors.Join(context.Canceled, context.DeadlineExceeded),
		errors.Join(&OwnerFenceLostError{}, &mysql.MySQLError{Number: 2013}),
	} {
		for _, set := range []func(*mysqlSinker2, error){(*mysqlSinker2).SetError, (*mysqlSinker2).setErrorIfNil} {
			s := &mysqlSinker2{}
			set(s, cause)
			require.ErrorIs(t, s.Error(), cause)
			want, _ := ClassifyRetryableError(cause)
			require.Equal(t, want, (&TableChangeStream{}).determineRetryable(s.Error()))
		}
	}
	unknown := errors.New("unknown sink failure")
	require.IsType(t, &moerr.Error{}, normalizeMysqlSinkerError(unknown))
	require.Nil(t, normalizeMysqlSinkerError(nil))
}

// transientGuardTarget answers the same real guarded reads as
// signatureGuardTarget, and can fail either read ONCE at a chosen level -
// the query itself (queryError non-nil) or the row iteration after the first
// row (rowError non-nil) - separating the two wrap sites the revalidation
// fence owns: the supported-query error and the row iteration/close error.
// The layout field serves the MySQL information_schema branch, so BOTH
// backend read paths are driven through the real mysqlSinker2 boundary.
type transientGuardTarget struct {
	mu        sync.Mutex
	identity  uint64
	signature [][]driver.Value
	layout    [][]driver.Value
	keys      [][]driver.Value
	queryErr  error
	rowErr    error
	forLayout bool
	begins    int
	commits   int
	rollbacks int
	exec      int
	dmlSQL    []string
	allSQL    []string
	events    []string
}

type transientGuardConnector struct{ state *transientGuardTarget }

func (c transientGuardConnector) Connect(context.Context) (driver.Conn, error) {
	return &transientGuardConn{state: c.state}, nil
}
func (c transientGuardConnector) Driver() driver.Driver { return transientGuardDriver{} }

type transientGuardDriver struct{}

func (transientGuardDriver) Open(string) (driver.Conn, error) { return nil, driver.ErrSkip }

type transientGuardConn struct{ state *transientGuardTarget }

func (*transientGuardConn) Prepare(string) (driver.Stmt, error)      { return nil, driver.ErrSkip }
func (*transientGuardConn) Close() error                             { return nil }
func (*transientGuardConn) CheckNamedValue(*driver.NamedValue) error { return nil }
func (c transientGuardConn) Begin() (driver.Tx, error) {
	c.state.mu.Lock()
	c.state.begins++
	c.state.mu.Unlock()
	return transientGuardTx{state: c.state}, nil
}

func (c transientGuardConn) QueryContext(_ context.Context, query string, _ []driver.NamedValue) (driver.Rows, error) {
	s := c.state
	switch {
	case strings.Contains(query, "INNODB_TABLES"):
		// The MySQL-backend physical identity guard: the same known
		// identity row the admission captured.
		return &guardResultRows{cols: []string{"server_uuid", "TABLE_ID"}, rows: [][]driver.Value{{"uuid", int64(42)}}}, nil
	case strings.Contains(query, "SELECT 1 FROM"):
		// The MySQL-path connection validation probe: an empty result row
		// set confirms the target is reachable without side effects.
		return &guardResultRows{cols: []string{"1"}}, nil
	case strings.Contains(query, "mo_cdc_target_identity"):
		return &guardResultRows{cols: []string{"id"}, rows: [][]driver.Value{{s.identity}}}, nil
	case strings.Contains(query, "mo_cdc_target_generation_signature"):
		s.mu.Lock()
		if s.queryErr != nil && !s.forLayout {
			errToReturn := s.queryErr
			s.queryErr = nil
			s.mu.Unlock()
			return nil, errToReturn
		}
		rows := s.signature
		rowErr := s.rowErr
		s.rowErr = nil
		s.mu.Unlock()
		if rowErr != nil {
			return &guardErrorRows{cols: []string{"column_ordinal", "column_name", "generation_class", "not_null", "typed_digest"}, rows: rows, err: rowErr}, nil
		}
		return &guardResultRows{cols: []string{"column_ordinal", "column_name", "generation_class", "not_null", "typed_digest"}, rows: rows}, nil
	case strings.Contains(query, "information_schema.statistics"), strings.Contains(query, "SHOW INDEX FROM"):
		s.mu.Lock()
		defer s.mu.Unlock()
		rows := s.keys
		if rows == nil {
			rows = [][]driver.Value{{"PRIMARY", int64(0), int64(1), "id", nil}}
		}
		cols := []string{"index_name", "non_unique", "seq_in_index", "column_name", "sub_part"}
		if strings.Contains(query, "SHOW INDEX FROM") {
			cols = []string{"Key_name", "Non_unique", "Seq_in_index", "Column_name", "Sub_part"}
		}
		return &guardResultRows{cols: cols, rows: rows}, nil
	case strings.Contains(query, "information_schema.columns"):
		s.mu.Lock()
		s.forLayout = true
		if s.queryErr != nil {
			errToReturn := s.queryErr
			s.queryErr = nil
			s.mu.Unlock()
			return nil, errToReturn
		}
		rows := s.layout
		rowErr := s.rowErr
		s.rowErr = nil
		s.mu.Unlock()
		if rowErr != nil {
			return &guardErrorRows{cols: []string{"column_name", "extra"}, rows: rows, err: rowErr}, nil
		}
		return &guardResultRows{cols: []string{"column_name", "extra"}, rows: rows}, nil
	}
	return nil, fmt.Errorf("unexpected query: %s", query)
}

func (c transientGuardConn) ExecContext(_ context.Context, query string, args []driver.NamedValue) (driver.Result, error) {
	// Decode the product's ACTUAL SQL envelope: the production executor
	// (v2FakeSql, sinker_v2_executor.go) ships the real assembled DML inside
	// the reuse-query named argument while the statement text is the
	// v2FakeSql placeholder, so observing only `query` would never see the
	// row statement. Extract the named-arg buffer, then classify THE REAL
	// statement (decodeDMLEnvelope also strips the pipeline's leading
	// timestamp comment prefix): the placeholder alone is NEVER a DML.
	effective := query
	for _, arg := range args {
		if arg.Name == mysql.ReuseQueryBuf {
			if buf, ok := arg.Value.([]byte); ok {
				effective = string(buf)
			}
		}
	}
	c.state.mu.Lock()
	c.state.exec++
	c.state.allSQL = append(c.state.allSQL, effective)
	if kind, isDML := decodeDMLEnvelope(effective); isDML {
		c.state.dmlSQL = append(c.state.dmlSQL, kind)
		c.state.events = append(c.state.events, "dml:"+kind)
	}
	c.state.mu.Unlock()
	return guardExecResult{}, nil
}

type transientGuardTx struct{ state *transientGuardTarget }

func (x transientGuardTx) Commit() error {
	x.state.mu.Lock()
	x.state.commits++
	x.state.events = append(x.state.events, fmt.Sprintf("commit:%d", x.state.commits))
	x.state.mu.Unlock()
	return nil
}
func (x transientGuardTx) Rollback() error {
	x.state.mu.Lock()
	x.state.rollbacks++
	x.state.mu.Unlock()
	return nil
}

// guardErrorRows yields its rows normally and then reports the typed error
// through the final Next call, so the error surfaces from the ROW ITERATION
// boundary rather than the query boundary.
type guardErrorRows struct {
	cols []string
	rows [][]driver.Value
	err  error
	idx  int
}

func (r *guardErrorRows) Columns() []string { return r.cols }
func (r *guardErrorRows) Close() error      { return nil }
func (r *guardErrorRows) Next(dest []driver.Value) error {
	if r.idx < len(r.rows) {
		copy(dest, r.rows[r.idx])
		r.idx++
		return nil
	}
	if r.err != nil {
		err := r.err
		r.err = nil
		return err
	}
	return io.EOF
}

// decodeDMLEnvelope classifies the statement the sinker actually executed,
// which may carry a leading generated comment envelope before the DML verb:
// strip any leading /* ... */ block, then require a row-statement verb.
// Anything else is NOT a DML observation.
func decodeDMLEnvelope(q string) (string, bool) {
	s := strings.TrimLeft(strings.TrimSpace(q), "\x00")
	if strings.HasPrefix(s, "/*") {
		end := strings.Index(s, "*/")
		if end < 0 {
			return "", false
		}
		s = strings.TrimSpace(s[end+2:])
	}
	for _, kind := range []string{"INSERT", "REPLACE", "DELETE", "UPDATE"} {
		if strings.HasPrefix(s, kind) {
			return kind, true
		}
	}
	return "", false
}

// TestTransientRevalidationErrorReplaysSameInterval proves the finding-2
// contract at the real transaction-manager boundary: a TYPED transient
// raised from either actual guarded read - at query level or at row level,
// on the MatrixOne signature path and the MySQL information_schema layout
// path - rolls the sink transaction back, leaves the tracked watermark
// pinned at the interval start, and stays CLASSIFIED RETRYABLE (the typed
// cause preserved by the %w wraps); the retried SAME interval then
// admits, executes and commits, and only then acknowledges to. The
// permanent drift control stays with the existing fence test above.
func TestTransientRevalidationErrorReplaysSameInterval(t *testing.T) {
	ordinary := [][]driver.Value{
		{int64(0), "id", "O", int64(1), int64(7)},
		{int64(1), "v", "O", int64(1), int64(8)},
	}
	layoutOrdinary := [][]driver.Value{
		{"id", ""},
		{"v", ""},
	}
	def := &plan.TableDef{Cols: []*plan.ColDef{{Name: "id", Typ: plan.Type{Id: int32(types.T_int32)}}}, Pkey: &plan.PrimaryKeyDef{Names: []string{"id"}}, Name2ColIndex: map[string]int32{"id": 0}}

	run := func(t *testing.T, sinkType string, queryFailErr, rowFailErr error, layoutRows bool) {
		// The admission-composed identity for this backend: the MO guard
		// reads the identity CALL and composes mo:<id>; the MySQL guard
		// reads @@server_uuid + TABLE_ID and composes mysql:<uuid>:<id>.
		sinkIdent := "mo:42"
		if layoutRows {
			sinkIdent = "mysql:uuid:42"
		}
		state := &transientGuardTarget{identity: 42, signature: ordinary, layout: layoutOrdinary,
			queryErr: queryFailErr, rowErr: rowFailErr}
		db := sql.OpenDB(transientGuardConnector{state})
		t.Cleanup(func() { require.NoError(t, db.Close()) })
		executor := &Executor{conn: db, retryTimes: 1, retryDuration: time.Minute}
		executor.initRetryPolicy()
		executor.retryPolicy.Backoff = nil
		builder, err := NewCDCStatementBuilder("sink", "t", def, 1024, false, omitGeneratedContractFor(def))
		require.NoError(t, err)
		ar := NewCdcActiveRoutine()
		dbTbl := &DbTableInfo{
			SourceDbName: "src", SourceTblName: "t",
			SinkDbName: "sink", SinkTblName: "t",
			TargetSinkType: sinkType,
			TargetIdentity: sinkIdent,
			GenerationContract: &CDCTargetGenerationContract{
				Copy:                []bool{true, true},
				TargetClass:         []byte{CDCColumnOrdinary, CDCColumnOrdinary},
				TargetNames:         []string{"id", "v"},
				TargetDigest:        []uint64{7, 8},
				ProjectionSensitive: true,
				targetKeys:          &cdcTargetKeys{primary: []string{"id"}},
			},
		}
		sinker := NewMysqlSinker2(executor, 1, "task", dbTbl, nil, builder, ar)
		ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
		t.Cleanup(cancel)
		mp, err := mpool.NewMPool(t.Name(), 0, mpool.NoFixed)
		require.NoError(t, err)
		t.Cleanup(func() { mpool.DeleteMPool(mp) })
		done := make(chan struct{})
		go func() { defer close(done); sinker.Run(ctx, ar) }()
		t.Cleanup(func() { sinker.Close(); cancel(); <-done })
		updater := newMockWatermarkUpdater()
		state.mu.Lock()
		updater.onPublish = func() {
			state.mu.Lock()
			state.events = append(state.events, "watermark")
			state.mu.Unlock()
		}
		state.mu.Unlock()
		tm := NewTransactionManager(sinker, updater, 1, "task", "src", "t")
		from, to := types.BuildTS(10, 0), types.BuildTS(20, 0)
		updater.watermarks[updater.keyString(tm.watermarkKey)] = from
		_ = layoutRows

		// First application: the guarded read fails with the typed transient.
		beginErr := tm.BeginTransaction(ctx, from, to)
		var firstErr error
		if beginErr != nil {
			firstErr = beginErr
		} else {
			sinker.sendCommand(NewInsertBatchCommand(buildBatch(t, mp, []int32{1}, to), mp, from, to))
			sinker.SendDummy()
			firstErr = sinker.Error()
			if firstErr == nil {
				commitErr := tm.CommitTransaction(ctx)
				require.NoError(t, commitErr)
			}
		}
		require.Error(t, firstErr, "the injected transient must surface")
		retryable, classified := ClassifyRetryableError(firstErr)
		require.True(t, classified, "the wrapped transient stays classified: sinkType=%s firstErr=%v", sinkType, firstErr)
		require.True(t, retryable, "the typed transient stays retryable: sinkType=%s firstErr=%v", sinkType, firstErr)
		state.mu.Lock()
		begins, commits, rollbacks := state.begins, state.commits, state.rollbacks
		state.mu.Unlock()
		require.Empty(t, state.dmlSQL,
			"no decoded row DML may reach the sink for a failed guarded read: dml=%q events=%q",
			state.dmlSQL, state.events)
		require.Zero(t, commits, "a failed interval must never commit")
		require.GreaterOrEqual(t, rollbacks, 1, "a failed interval must roll back")
		require.False(t, updater.updateCalled, "a failed interval must not reach the watermark owner")
		require.Equal(t, from, updater.watermarks[updater.keyString(tm.watermarkKey)],
			"the watermark must stay pinned at the interval start")
		require.NotContainsf(t, state.events, "watermark",
			"a failed interval must never publish a watermark: trace=%q", state.events)
		_ = begins

		// The FAKE DRIVER below answers the guarded reads and records every
		// effective statement bytes from the Executor's named reuse-buffer
		// argument; the separate MOCK UPDATER owns the watermark publication
		// state, so the event trace observes both real seams.
		// Second application of the SAME interval: the guard now succeeds,
		// the batch executes, the transaction commits, and only then the
		// watermark acknowledges to. A terminal BEGIN failure stops the
		// first sinker (it ran to completion above), and the real stream
		// retry re-establishes a FRESH sinker session bound to the SAME
		// watermark owner and the SAME target state - so the replay below
		// constructs that fresh sinker exactly as the production retry does.
		executor2 := &Executor{conn: db, retryTimes: 1, retryDuration: time.Minute}
		executor2.initRetryPolicy()
		executor2.retryPolicy.Backoff = nil
		builder2, bErr := NewCDCStatementBuilder("sink", "t", def, 1024, false, omitGeneratedContractFor(def))
		require.NoError(t, bErr)
		ar2 := NewCdcActiveRoutine()
		sinker2 := NewMysqlSinker2(executor2, 1, "task", dbTbl, nil, builder2, ar2)
		done2 := make(chan struct{})
		go func() { defer close(done2); sinker2.Run(ctx, ar2) }()
		t.Cleanup(func() { sinker2.Close(); <-done2 })
		tm2 := NewTransactionManager(sinker2, updater, 1, "task", "src", "t")
		require.NoError(t, tm2.BeginTransaction(ctx, from, to))
		sinker2.sendCommand(NewInsertBatchCommand(buildBatch(t, mp, []int32{1}, to), mp, from, to))
		sinker2.SendDummy()
		require.NoError(t, sinker2.Error())
		require.NoError(t, tm2.CommitTransaction(ctx))
		state.mu.Lock()
		commitsAfter := state.commits
		beginsAfter := state.begins
		execAfter := state.exec
		seenDml := append([]string(nil), state.dmlSQL...)
		seenAll := append([]string(nil), state.allSQL...)
		state.mu.Unlock()
		require.NotEmpty(t, seenAll,
			"the retried interval must execute against the target: executed=%q builder_dml=%q begins_after=%d commits_after=%d exec=%d",
			seenAll, seenDml, beginsAfter, commitsAfter, execAfter)
		require.Positive(t, commitsAfter, "the retried interval must commit")
		require.True(t, updater.updateCalled, "only a committed interval acknowledges")
		require.Equal(t, to, updater.watermarks[updater.keyString(tm.watermarkKey)],
			"the watermark advances to the committed interval endpoint")
		// The deterministic acknowledgement order observed through the
		// shared event trace fed by the fake driver (DML, commit) and the
		// watermark publication callback: row DML executes first, the
		// transaction commits second, and only then the watermark publishes
		// the interval endpoint.
		state.mu.Lock()
		trace := append([]string(nil), state.events...)
		seenAllCopy := append([]string(nil), state.allSQL...)
		state.mu.Unlock()
		dmlAt, commitAt, wmAt := -1, -1, -1
		dmlCount, commitCount, wmCount := 0, 0, 0
		for i, ev := range trace {
			switch {
			case strings.HasPrefix(ev, "dml:"):
				dmlAt = i
				dmlCount++
			case strings.HasPrefix(ev, "commit:"):
				commitAt = i
				commitCount++
			case ev == "watermark":
				wmAt = i
				wmCount++
			}
		}
		// EXACT COUNTS, EXACT STATEMENT, EXACT ORDER: the retried range
		// [10-0, 20-0) may deliver exactly ONE real row DML - the genuine
		// writable-key ODKU upsert for id=1 carrying this interval's
		// comment - then exactly ONE driver Commit and exactly ONE updater
		// watermark publication to=20-0. The reserved 5-byte header and
		// the interval comment are part of the observed bytes, so a wrong
		// statement, a duplicated execution or an out-of-order publication
		// all fail here.
		require.Equalf(t, 1, dmlCount, "exactly one row DML: trace=%q", trace)
		require.Equalf(t, 1, commitCount, "exactly one driver Commit: trace=%q", trace)
		require.Equalf(t, 1, wmCount, "exactly one watermark publication: trace=%q", trace)
		expectedEffective := "\x00\x00\x00\x00\x00/* [" + from.ToString() + ", " + to.ToString() + ") */ " +
			"INSERT INTO `sink`.`t` (`id`) VALUES (1) ON DUPLICATE KEY UPDATE `id`=VALUES(`id`);"
		require.Lenf(t, seenAllCopy, 1, "exactly one effective statement may reach the target: %q", seenAllCopy)
		require.Equalf(t, expectedEffective, seenAllCopy[0],
			"the observed statement must be the exact genuine guarded INSERT with the expected interval comment and the writable-key ODKU: got=%q", seenAllCopy[0])
		require.Truef(t, dmlAt >= 0 && commitAt > dmlAt && wmAt > commitAt,
			"the observed order must be DML then COMMIT then watermark publication: trace=%q", trace)
		require.Equalf(t, to, updater.watermarks[updater.keyString(tm.watermarkKey)],
			"the publication must carry the interval endpoint to")
		// EMIT the observed evidence of this passing case so the raw log
		// carries the exact statement bytes, the full event trace and the
		// published watermark.
		t.Logf("variant sink=%s: statement=%q trace=%q watermark=%s",
			sinkType, seenAllCopy[0], trace, to.ToString())
	}

	t.Run("mo signature query transient", func(t *testing.T) {
		run(t, CDCSinkType_MO, moerr.NewTxnNeedRetryNoCtx(), nil, false)
	})
	t.Run("mo signature row transient", func(t *testing.T) {
		run(t, CDCSinkType_MO, nil, moerr.NewTxnNeedRetryNoCtx(), false)
	})
	t.Run("mysql layout query transient", func(t *testing.T) {
		run(t, "mysql", &gomysql.MySQLError{Number: 1213, Message: "Deadlock found when trying to get lock"}, nil, true)
	})
	t.Run("mysql layout row transient", func(t *testing.T) {
		run(t, "mysql", nil, &gomysql.MySQLError{Number: 1213, Message: "Deadlock found when trying to get lock"}, true)
	})
}

// Drive the actual sink transaction manager through a copied generated
// column. The portable writer must stop before DML and never publish a
// watermark for an interval containing an unrepresentable float.
func TestCDCNonFinitePortableIntervalNeverAcks(t *testing.T) {
	for _, tc := range []struct {
		name   string
		value  float64
		reject bool
	}{
		{"finite", 1.25, false}, {"nonfinite", math.NaN(), true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			state := &transientGuardTarget{identity: 42, layout: [][]driver.Value{{"id", ""}, {"g", ""}}}
			db := sql.OpenDB(transientGuardConnector{state})
			t.Cleanup(func() { require.NoError(t, db.Close()) })
			executor := &Executor{conn: db, retryTimes: 1, retryDuration: time.Minute}
			executor.initRetryPolicy()
			executor.retryPolicy.Backoff = nil
			def := &plan.TableDef{Cols: []*plan.ColDef{{Name: "id", Typ: plan.Type{Id: int32(types.T_int32)}}, {Name: "g", Typ: plan.Type{Id: int32(types.T_float64)}, GeneratedCol: &plan.GeneratedCol{IsStored: true}}},
				Pkey: &plan.PrimaryKeyDef{Names: []string{"id"}}, Name2ColIndex: map[string]int32{"id": 0, "g": 1}}
			contract := &CDCTargetGenerationContract{Copy: []bool{true, true}, TargetClass: []byte{CDCColumnOrdinary, CDCColumnOrdinary}, TargetNames: []string{"id", "g"}, TargetDigest: []uint64{0, 0}, ProjectionSensitive: true, targetKeys: &cdcTargetKeys{primary: []string{"id"}}}
			builder, err := NewCDCStatementBuilder("sink", "t", def, 1024, false, contract)
			require.NoError(t, err)
			ar := NewCdcActiveRoutine()
			info := &DbTableInfo{SourceDbName: "src", SourceTblName: "t", SinkDbName: "sink", SinkTblName: "t", TargetSinkType: CDCSinkType_MySQL, TargetIdentity: "mysql:uuid:42", GenerationContract: contract}
			sinker := NewMysqlSinker2(executor, 1, "task", info, nil, builder, ar)
			ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
			t.Cleanup(cancel)
			mp := newBuilderTestMPool(t)
			done := make(chan struct{})
			go func() { defer close(done); sinker.Run(ctx, ar) }()
			t.Cleanup(func() { sinker.Close(); cancel(); <-done })
			updater := newMockWatermarkUpdater()
			tm := NewTransactionManager(sinker, updater, 1, "task", "src", "t")
			from, to := types.BuildTS(10, 0), types.BuildTS(20, 0)
			updater.watermarks[updater.keyString(tm.watermarkKey)] = from
			require.NoError(t, tm.BeginTransaction(ctx, from, to))
			bat := batch.NewWithSize(2)
			owned := true
			t.Cleanup(func() {
				if owned {
					bat.Clean(mp)
				}
			})
			bat.Vecs[0] = vector.NewVec(types.T_int32.ToType(), mp)
			bat.Vecs[1] = vector.NewVec(types.T_float64.ToType(), mp)
			for i, v := range []float64{2.5, tc.value} {
				require.NoError(t, vector.AppendFixed(bat.Vecs[0], int32(i+1), false, mp))
				require.NoError(t, vector.AppendFixed(bat.Vecs[1], v, false, mp))
			}
			bat.SetRowCount(2)
			owned = false // The queued command now owns the batch.
			sinker.sendCommand(NewInsertBatchCommand(bat, mp, from, to))
			sinker.SendDummy()
			if tc.reject {
				require.ErrorContains(t, sinker.Error(), "cannot preserve non-finite")
				require.ErrorContains(t, tm.CommitTransaction(ctx), "cannot preserve non-finite")
				require.NoError(t, tm.EnsureCleanup(ctx))
				require.False(t, updater.updateCalled)
				require.Equal(t, from, updater.watermarks[updater.keyString(tm.watermarkKey)])
				state.mu.Lock()
				defer state.mu.Unlock()
				require.Empty(t, state.dmlSQL)
				require.Zero(t, state.commits)
				require.GreaterOrEqual(t, state.rollbacks, 1)
			} else {
				require.NoError(t, sinker.Error())
				require.NoError(t, tm.CommitTransaction(ctx))
				require.True(t, updater.updateCalled)
				require.Equal(t, to, updater.watermarks[updater.keyString(tm.watermarkKey)])
				state.mu.Lock()
				defer state.mu.Unlock()
				require.Len(t, state.dmlSQL, 1)
				require.Equal(t, 1, state.commits)
			}
		})
	}
}

type beginTimingSinker struct {
	*mysqlSinker2
	early           bool
	releaseBegin    chan struct{}
	beginPending    bool
	prematureChecks int
}

func (s *beginTimingSinker) SendBegin() {
	s.mysqlSinker2.SendBegin()
	if !s.early {
		s.beginPending = true
	}
}

func (s *beginTimingSinker) SendDummy() {
	if s.beginPending {
		s.beginPending = false
		s.releaseBegin <- struct{}{}
	}
	s.mysqlSinker2.SendDummy()
}

func (s *beginTimingSinker) Error() error {
	err := s.mysqlSinker2.Error()
	if s.beginPending {
		// Let the test finish if the BEGIN barrier is missing.
		s.beginPending = false
		s.prematureChecks++
		s.releaseBegin <- struct{}{}
	}
	return err
}

func TestTableChangeStreamBeginErrorOverMySQL(t *testing.T) {
	for _, mode := range []struct {
		name  string
		hint  engine.ChangesHandle_Hint
		split bool
	}{
		{"snapshot", engine.ChangesHandle_Snapshot, false},
		{"incremental", engine.ChangesHandle_Tail_done, false},
		{"stable_split_snapshot", engine.ChangesHandle_Snapshot, true},
	} {
		t.Run(mode.name, func(t *testing.T) {
			t.Run("early", func(t *testing.T) { testTableChangeStreamBeginErrorOverMySQL(t, mode.hint, mode.split, true) })
			t.Run("late", func(t *testing.T) { testTableChangeStreamBeginErrorOverMySQL(t, mode.hint, mode.split, false) })
		})
	}
}

func testTableChangeStreamBeginErrorOverMySQL(t *testing.T, hint engine.ChangesHandle_Hint, split, early bool) {
	t.Helper()
	const busy = moerr.ErrAllCNServersBusy
	for _, tc := range []struct {
		name        string
		beginErrors []uint16
		reconnect   bool
		begins      int
		commits     bool
	}{
		{name: "normal", begins: 1, commits: true},
		{name: "busy then recovers", beginErrors: []uint16{busy}, begins: 2, commits: true},
		{name: "deadlock then recovers", beginErrors: []uint16{1213}, begins: 2, commits: true},
		{name: "busy exhausts budget", beginErrors: []uint16{busy, busy, busy}, begins: 3},
		{name: "alternating errors exhaust busy budget", beginErrors: []uint16{busy, 1213, busy, 1213, busy, 1213}, begins: 5},
		{name: "busy reconnect then recovers", reconnect: true, begins: 1, commits: true},
		{name: "permission denied", beginErrors: []uint16{1045}, begins: 1},
	} {
		if tc.reconnect && (!split || !early) {
			continue
		}
		t.Run(tc.name, func(t *testing.T) {
			updater := &beginRetryWatermarkUpdater{watermarkUpdaterStub: newWatermarkUpdaterStub()}
			updater.setSkipRemove(true)
			opts := []tableStreamHarnessOption{withHarnessWatermarkUpdater(updater), withHarnessFrequency(time.Hour)}
			epoch := types.BuildTS(80, 0)
			end := types.BuildTS(100, 0) // The harness's current source snapshot.
			if split {
				opts = append(opts, withHarnessInitSnapshotSplitTxn(true), withHarnessInitialSnapshotEpoch(epoch))
				end = epoch
			}
			// End after the interval under test, even if a tick races cancellation
			// just after the watermark update.
			h := newTableStreamHarness(t, append(opts, withHarnessEndTs(end))...)
			require.Equal(t, split, h.stream.dataProcessor.initSnapshotSplitTxn)
			ctx, cancel := context.WithTimeout(h.Context(), 5*time.Second)
			t.Cleanup(cancel)
			h.ctx = ctx
			h.stream.maxRetryCount = 2
			h.stream.retryBackoffBase = time.Millisecond
			key := h.stream.watermarkKey
			from := types.BuildTS(10, 0)
			if hint == engine.ChangesHandle_Snapshot {
				from = types.TS{}
			}
			updater.watermarks[updater.keyString(key)] = from
			beforeCommit := make(chan types.TS, 1)
			releaseBegin := make(chan struct{}, 1)
			begins := 0
			var handshakeError uint16
			if tc.reconnect {
				handshakeError = busy
			}
			server := startFakeMySQLServerWithReconnect(t, func(query string) uint16 {
				switch query {
				case "START TRANSACTION":
					if !early {
						select {
						case <-releaseBegin:
						case <-ctx.Done():
							return 0
						}
					}
					begins++
					if begins <= len(tc.beginErrors) {
						return tc.beginErrors[begins-1]
					}
				case "COMMIT":
					current, _ := updater.GetFromCache(ctx, key)
					select {
					case beforeCommit <- current:
					default:
					}
				}
				return 0
			}, handshakeError)
			host, port := server.addr(t)
			cfg, err := makeMysqlConfig("user", "password", host, port, "5s")
			require.NoError(t, err)
			cfg.MaxAllowedPacket = 64 << 20
			cfg.InterpolateParams = tc.reconnect
			db, err := tryConn(ctx, cfg)
			require.NoError(t, err)
			t.Cleanup(func() { require.NoError(t, db.Close()) })

			def := &plan.TableDef{
				Cols: []*plan.ColDef{{Name: "id", Typ: plan.Type{Id: int32(types.T_int32)}}},
				Pkey: &plan.PrimaryKeyDef{Names: []string{"id"}}, Name2ColIndex: map[string]int32{"id": 0},
			}
			builder, err := NewCDCStatementBuilder("dst", "t", def, 1024, false, omitGeneratedContractFor(def))
			require.NoError(t, err)
			ar := h.NewActiveRoutine()
			sinkWatermark := &CDCWatermarkUpdater{cacheCommitted: map[WatermarkKey]types.TS{*key: from}}
			executor := &Executor{conn: db}
			ownerChecks := 0
			if tc.reconnect {
				require.NoError(t, executor.AcquireTargetLock(ctx, "account/task/db/table", func(context.Context) error {
					ownerChecks++
					return nil
				}, nil))
				require.NoError(t, executor.ReleaseTargetLock())
				// Drop the idle session so next GET_LOCK must first connect again.
				db.SetMaxIdleConns(0)
				db.SetMaxIdleConns(1)
			}
			sinker := &beginTimingSinker{
				mysqlSinker2: NewMysqlSinker2(executor, 1, "task1", h.stream.tableInfo, sinkWatermark, builder, ar),
				early:        early, releaseBegin: releaseBegin,
			}
			h.stream.sinker = sinker
			h.stream.txnManager.sinker = sinker
			h.stream.dataProcessor.sinker = sinker
			done := make(chan struct{})
			go func() { defer close(done); sinker.Run(ctx, ar) }()
			t.Cleanup(func() { sinker.Close(); cancel(); <-done })

			updater.withUpdateError(func(int) error { cancel(); return nil })
			keys := []int32{1, 2}
			collections := 0
			h.SetCollectFactory(func(start, end types.TS) (engine.ChangesHandle, error) {
				require.Equal(t, from, start, "replay must start at the unadvanced checkpoint")
				collections++
				if collections > 1 && hint == engine.ChangesHandle_Snapshot && !split {
					// A fresh snapshot omits row 1 after an intervening delete.
					keys = []int32{2}
				}
				return newImmediateChangesHandle([]changeBatch{{
					insert: createTestBatch(t, h.MP(), end, keys), hint: hint,
				}}), nil
			})
			streamErr := h.RunStream(ar)
			require.Zero(t, sinker.prematureChecks, "target BEGIN must complete before checking its result")
			calls := h.CollectCallsSnapshot()
			attempts := tc.begins
			if tc.reconnect {
				attempts++ // Checkout failed before GET_LOCK or START TRANSACTION.
			}
			require.Len(t, calls, attempts, "collect once per attempt")
			for _, call := range calls {
				require.Equal(t, calls[0], call)
				if split {
					require.Equal(t, epoch, call.to)
				}
			}
			if tc.reconnect || len(tc.beginErrors) > 0 {
				wantCode := handshakeError
				if len(tc.beginErrors) > 0 {
					index := min(tc.begins, len(tc.beginErrors)) - 1
					wantCode = tc.beginErrors[index]
				}
				var wire *mysql.MySQLError
				require.ErrorAs(t, streamErr, &wire)
				require.Equal(t, wantCode, wire.Number)
			}

			var queries []string
			for len(server.queries) > 0 {
				queries = append(queries, <-server.queries)
			}
			select {
			case serverErr := <-server.errs:
				require.NoError(t, serverErr)
			default:
			}
			require.NotEmpty(t, queries)
			require.Regexp(t, `^SET (time_zone = '[^']+', )?sql_mode = TRIM\(`, queries[0])
			queries = queries[1:] // Connection initialization precedes transaction traffic.
			if tc.reconnect {
				require.Equal(t, 2, ownerChecks, "revalidate the owner after acquiring the new lock")
				require.Len(t, queries, 8)
				require.True(t, strings.HasPrefix(queries[0], "SELECT GET_LOCK("), queries)
				require.True(t, strings.HasPrefix(queries[1], "SELECT RELEASE_LOCK("), queries)
				require.Regexp(t, `^SET (time_zone = '[^']+', )?sql_mode = TRIM\(`, queries[2])
				require.Equal(t, queries[0], queries[3], "reacquire the same target lock")
				require.Equal(t, queries[1], queries[7], "release the new session lock after commit")
				queries = queries[4:7]
			}
			current, err := updater.GetFromCache(t.Context(), key)
			require.NoError(t, err)
			if tc.commits {
				require.Len(t, queries, tc.begins+2)
				require.Contains(t, queries[tc.begins], "INSERT INTO `dst`.`t`")
				values := "VALUES (1),(2);"
				if len(tc.beginErrors) != 0 && hint == engine.ChangesHandle_Snapshot && !split {
					values = "VALUES (2);"
				}
				require.True(t, strings.Contains(queries[tc.begins], strings.TrimSuffix(values, ";")), queries[tc.begins])
				require.Equal(t, "COMMIT", queries[tc.begins+1])
				require.Len(t, beforeCommit, 1)
				require.Equal(t, from, <-beforeCommit)
				require.Equal(t, calls[0].to, current)
				require.EqualValues(t, 1, updater.updateCalls.Load())
			} else {
				require.Len(t, queries, tc.begins)
				require.Equal(t, from, current)
				require.Zero(t, updater.updateCalls.Load())
				require.Len(t, updater.errMsgs, 1)
				require.False(t, ShouldRetry(ParseErrorMetadata(FormatErrorMetadata(BuildErrorMetadata(nil, &ErrorRecord{
					Error: errors.New(updater.errMsgs[0]), IsRetryable: updater.retryable,
				})))), "reader exit must persist a terminal failure")
			}
			for _, query := range queries[:tc.begins] {
				require.Equal(t, "START TRANSACTION", query)
			}
			require.Zero(t, h.MP().CurrNB(), "attempts must release their change batches")
		})
	}
}

type beginRetryWatermarkUpdater struct {
	*watermarkUpdaterStub
	retryable bool
}

func (u *beginRetryWatermarkUpdater) UpdateWatermarkErrMsg(ctx context.Context, key *WatermarkKey, message string, info *ErrorContext) error {
	u.retryable = info != nil && info.IsRetryable
	return u.watermarkUpdaterStub.UpdateWatermarkErrMsg(ctx, key, message, info)
}

func TestCDCStreamBusyRequiresTargetBegin(t *testing.T) {
	stream := &TableChangeStream{}
	for _, cause := range []error{
		moerr.NewAllCNServersBusyNoCtx(),
		&mysql.MySQLError{Number: moerr.ErrAllCNServersBusy, Message: "network unavailable"},
		&gomysql.MySQLError{Number: moerr.ErrAllCNServersBusy, Message: "connection unavailable"},
	} {
		err := fmt.Errorf("target statement: %w", cause)
		require.ErrorIs(t, normalizeMysqlSinkerError(err), cause)
		require.False(t, stream.determineRetryable(err))
		require.True(t, stream.determineRetryable(&RetryableOwnerFenceError{err: err}))
		require.True(t, stream.determineRetryable(newRetryableTargetLockError(err)))
		connection := newRetryableConnectionError(err)
		require.ErrorIs(t, normalizeMysqlSinkerError(connection), cause)
		require.True(t, stream.determineRetryable(connection))
		require.False(t, stream.determineRetryable(errors.Join(context.Canceled, connection)))
		require.ErrorIs(t, classifyCDCTargetSQLError(err), err)
		require.False(t, IsRetryableConnectionError(classifyCDCTargetSQLError(err)))
		begin := &targetBeginBusyError{err}
		require.True(t, stream.determineRetryable(begin))
		require.False(t, stream.determineRetryable(errors.Join(context.Canceled, begin)))
	}
}
