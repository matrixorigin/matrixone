// Copyright 2022 Matrix Origin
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

package sqlexec

import (
	"context"
	"errors"
	"time"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	moruntime "github.com/matrixorigin/matrixone/pkg/common/runtime"
	"github.com/matrixorigin/matrixone/pkg/defines"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/txn/client"
	"github.com/matrixorigin/matrixone/pkg/util/executor"
	"github.com/matrixorigin/matrixone/pkg/vm/engine"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
)

// SqlContext stores required information for background SQLInternalExecutor
type SqlContext struct {
	Ctx                 context.Context
	CNUuid              string
	TxnOperator         client.TxnOperator
	AccountId           uint32
	ResolveVariableFunc func(varName string, isSystemVar, isGlobalVar bool) (interface{}, error)
}

func NewSqlContext(ctx context.Context,
	cnuuid string,
	txnOperator client.TxnOperator,
	accountid uint32,
	resolveVariableFunc func(varName string, isSystemVar, isGlobalVar bool) (interface{}, error),
) *SqlContext {
	return &SqlContext{Ctx: ctx, CNUuid: cnuuid, TxnOperator: txnOperator, AccountId: accountid, ResolveVariableFunc: resolveVariableFunc}
}

func (s *SqlContext) GetService() string {
	return s.CNUuid
}

func (s *SqlContext) Txn() client.TxnOperator {
	return s.TxnOperator
}

func (s *SqlContext) GetResolveVariableFunc() func(varName string, isSystemVar, isGlobalVar bool) (interface{}, error) {
	return s.ResolveVariableFunc
}

func (s *SqlContext) SetResolveVariableFunc(f func(varName string, isSystemVar, isGlobalVar bool) (interface{}, error)) {
	s.ResolveVariableFunc = f
}

// SqlProcess is the wrapper for both process.Process and background SQLContext
// SqlProcess enable the API to run in both frontend and background with InternalSQLExecutor
// process.Process always exists in frontend.
// However, process.Process does not exist in background job.
// SqlContext with required infos such as context.Context, CNUUID, TxnOperator and AccountId enable
// to run SQL with InternalSQLExecutor.
// Either process.Process or SqlContext is used in SqlProcess.
// We will look for process.Process first before SqlContext
type SqlProcess struct {
	Proc   *process.Process
	SqlCtx *SqlContext

	// Optional RuntimeFilterSpec
	RuntimeFilterSpecs []*plan.RuntimeFilterSpec
	// Optional doc_id membership-filter bytes (tagged docfilter payload) for the ivf entries scan.
	IvfMembershipFilter []byte
	// Optional doc_id membership-filter bytes (tagged docfilter payload) for the fulltext index scan.
	FulltextMembershipFilter []byte

	// Optional IndexReaderParam attached by vector index runtime.
	// Used to drive additional filtering in internal SQL executor (e.g. ivf entries scan).
	IndexReaderParam *plan.IndexReaderParam
}

func NewSqlProcess(proc *process.Process) *SqlProcess {
	return &SqlProcess{Proc: proc}
}

func NewSqlProcessWithContext(ctx *SqlContext) *SqlProcess {
	return &SqlProcess{SqlCtx: ctx}
}

func (s *SqlProcess) StatementOption() executor.StatementOption {
	option := executor.StatementOption{}.WithDisableLog()
	if s.Proc != nil && s.Proc.Base != nil {
		info := s.Proc.GetSessionInfo()
		option = option.WithSessionIdentity(info.Account, info.Role)
	}
	return option
}

func (s *SqlProcess) GetContext() context.Context {
	if s.Proc != nil {
		return s.Proc.Ctx
	}
	return s.SqlCtx.Ctx
}

func (s *SqlProcess) GetTopContext() context.Context {
	if s.Proc != nil {
		return s.Proc.GetTopContext()
	}
	return s.SqlCtx.Ctx
}

func (s *SqlProcess) GetResolveVariableFunc() func(varName string, isSystemVar, isGlobalVar bool) (interface{}, error) {
	if s.Proc != nil {
		return s.Proc.GetResolveVariableFunc()
	}
	if s.SqlCtx != nil {
		return s.SqlCtx.GetResolveVariableFunc()
	}
	return nil
}

// Txn returns the transaction used by internal index reads.
func (s *SqlProcess) Txn() client.TxnOperator {
	if s.Proc != nil {
		return s.Proc.GetTxnOperator()
	}
	return s.SqlCtx.Txn()
}

// GetService returns the CN UUID (service name) of the underlying proc or SqlContext.
// Captured at load so a later background query (e.g. the cache IsStale check) can reach
// the internal SQL executor by service name.
func (s *SqlProcess) GetService() string {
	if s.Proc != nil {
		return s.Proc.GetService()
	}
	return s.SqlCtx.GetService()
}

// GetAccountID returns the tenant account id of the underlying proc or SqlContext.
func (s *SqlProcess) GetAccountID() (uint32, error) {
	if s.Proc != nil {
		return defines.GetAccountId(s.Proc.Ctx)
	}
	return s.SqlCtx.AccountId, nil
}

// run SQL in batch mode. Result batches will stored in memory and return once all result batches received.
func RunSql(sqlproc *SqlProcess, sql string) (executor.Result, error) {
	return runSQL(sqlproc.GetTopContext(), sqlproc, sql, sqlproc.StatementOption())
}

// RunIvfExactSearch executes one typed key chunk in the caller's transaction
// and observes cancellation of the caller's pipeline.
func RunIvfExactSearch(sqlproc *SqlProcess, sql string, keys []byte) (executor.Result, error) {
	ctx := context.WithValue(sqlproc.GetContext(), defines.IvfExactSearch{}, true)
	stmt := sqlproc.StatementOption().WithParams([]string{string(keys)})
	scoped := *sqlproc
	scoped.IvfMembershipFilter = nil
	return runSQL(ctx, &scoped, sql, stmt)
}

// RunIvfIntegerSetSearch supplies the same complete set to the entries reader
// for pruning and to its SQL predicate for exact qualification before LIMIT.
func RunIvfIntegerSetSearch(sqlproc *SqlProcess, sql string, keys []byte) (executor.Result, error) {
	ctx := context.WithValue(sqlproc.GetContext(), defines.IvfExactSearch{}, true)
	ctx = context.WithValue(ctx, defines.IvfIntegerSetSearch{}, true)
	ctx = context.WithValue(ctx, defines.IvfMembershipFilter{}, keys)
	stmt := sqlproc.StatementOption().WithParams([]string{string(keys)})
	scoped := *sqlproc
	scoped.IvfMembershipFilter = keys
	return runSQL(ctx, &scoped, sql, stmt)
}

// RunIvfCandidateSearch uses the entries bitmap for reader pruning and allows
// native score Top-K. The caller verifies the complete candidate certificate.
func RunIvfCandidateSearch(sqlproc *SqlProcess, sql string, keys []byte) (executor.Result, error) {
	ctx := context.WithValue(sqlproc.GetContext(), defines.IvfIntegerSetSearch{}, true)
	ctx = context.WithValue(ctx, defines.IvfCandidateSearch{}, true)
	ctx = context.WithValue(ctx, defines.IvfMembershipFilter{}, keys)
	scoped := *sqlproc
	scoped.IvfMembershipFilter = keys
	return runSQL(ctx, &scoped, sql, scoped.StatementOption())
}

func runSQL(ctx context.Context, sqlproc *SqlProcess, sql string, stmt executor.StatementOption) (executor.Result, error) {
	if sqlproc.Proc != nil {
		proc := sqlproc.Proc
		v, ok := moruntime.ServiceRuntime(proc.GetService()).GetGlobalVariables(moruntime.InternalSQLExecutor)
		if !ok {
			panic("missing lock service")
		}

		// Attach optional membership filter payload to context for internal executor.
		if len(sqlproc.IvfMembershipFilter) > 0 {
			ctx = context.WithValue(ctx, defines.IvfMembershipFilter{}, sqlproc.IvfMembershipFilter)
		}
		if len(sqlproc.FulltextMembershipFilter) > 0 {
			ctx = context.WithValue(ctx, defines.FulltextMembershipFilter{}, sqlproc.FulltextMembershipFilter)
		}
		// Attach optional DistRange to context for internal executor.
		if sqlproc.IndexReaderParam != nil {
			ctx = context.WithValue(ctx, defines.IvfReaderParam{}, sqlproc.IndexReaderParam)
		}
		accountId, err := defines.GetAccountId(proc.Ctx)
		if err != nil {
			return executor.Result{}, err
		}
		//-------------------------------------------------------

		exec := v.(executor.SQLExecutor)
		opts := executor.Options{}.
			// All runSql and runSqlWithResult is a part of input sql, can not incr statement.
			// All these sub-sql's need to be rolled back and retried en masse when they conflict in pessimistic mode
			WithDisableIncrStatement().
			WithTxn(proc.GetTxnOperator()).
			WithDatabase(proc.GetSessionInfo().Database).
			WithTimeZone(proc.GetSessionInfo().TimeZone).
			WithAccountID(accountId).
			WithCNLabels(proc.GetSessionInfo().CNLabels).
			WithQuerySchedulingIntent(proc.GetSessionInfo().QuerySchedulingIntent).
			WithResolveVariableFunc(proc.GetResolveVariableFunc()).
			WithFrontend(proc.Base.IsFrontend).
			WithStatementOption(stmt)
		return exec.Exec(ctx, sql, opts)
	} else {

		sqlctx := sqlproc.SqlCtx
		v, ok := moruntime.ServiceRuntime(sqlctx.GetService()).GetGlobalVariables(moruntime.InternalSQLExecutor)
		if !ok {
			panic("missing lock service")
		}

		accountId := sqlctx.AccountId

		exec := v.(executor.SQLExecutor)
		// SqlCtx is the background entry point (no frontend session) —
		// inherits the default IsFrontend=false (i.e. background).
		opts := executor.Options{}.
			// All runSql and runSqlWithResult is a part of input sql, can not incr statement.
			// All these sub-sql's need to be rolled back and retried en masse when they conflict in pessimistic mode
			WithDisableIncrStatement().
			WithTxn(sqlctx.Txn()).
			WithAccountID(accountId).
			WithResolveVariableFunc(sqlctx.GetResolveVariableFunc()).
			WithStatementOption(stmt)
		return exec.Exec(ctx, sql, opts)

	}
}

// RunSqlAutoCommit runs a read-only SQL in a BACKGROUND context with an executor-managed
// (auto-commit) txn — no caller sqlproc/txn required, only the CN UUID + tenant. The
// internal SQL executor holds the engine/txnClient, so omitting WithTxn makes it
// create+commit its own txn (Options.ExistsTxn()==false). Used by the vector-index cache's
// IsStale freshness check, which runs on the housekeeping goroutine long after the loading
// query's txn is gone; it captures cnUUID+accountID at load and re-queries here. The caller
// owns ctx (deadline/cancel) and must Close the returned Result.
func RunSqlAutoCommit(ctx context.Context, cnUUID string, accountID uint32, db, sql string) (executor.Result, error) {
	v, ok := moruntime.ServiceRuntime(cnUUID).GetGlobalVariables(moruntime.InternalSQLExecutor)
	if !ok {
		return executor.Result{}, moerr.NewInternalErrorNoCtx("RunSqlAutoCommit: missing internal sql executor")
	}
	exec := v.(executor.SQLExecutor)
	ctx = context.WithValue(ctx, defines.TenantIDKey{}, accountID)
	opts := executor.Options{}.
		WithDisableIncrStatement().
		WithAccountID(accountID).
		WithStatementOption(executor.StatementOption{}.WithDisableLog())
	if db != "" {
		opts = opts.WithDatabase(db)
	}
	return exec.Exec(ctx, sql, opts)
}

// run SQL in WithStreaming() and pass the channel to SQL executor
func RunStreamingSql(
	ctx context.Context,
	sqlproc *SqlProcess,
	sql string,
	stream_chan chan executor.Result,
	error_chan chan error,
) (executor.Result, error) {

	if sqlproc.Proc != nil {
		proc := sqlproc.Proc
		v, ok := moruntime.ServiceRuntime(proc.GetService()).GetGlobalVariables(moruntime.InternalSQLExecutor)
		if !ok {
			panic("missing lock service")
		}

		//-------------------------------------------------------
		// Attach optional membership filter payload to context for internal executor.
		if len(sqlproc.IvfMembershipFilter) > 0 {
			ctx = context.WithValue(ctx, defines.IvfMembershipFilter{}, sqlproc.IvfMembershipFilter)
		}
		if len(sqlproc.FulltextMembershipFilter) > 0 {
			ctx = context.WithValue(ctx, defines.FulltextMembershipFilter{}, sqlproc.FulltextMembershipFilter)
		}
		accountId, err := defines.GetAccountId(proc.Ctx)
		if err != nil {
			return executor.Result{}, err
		}
		//-------------------------------------------------------
		exec := v.(executor.SQLExecutor)
		opts := executor.Options{}.
			// All runSql and runSqlWithResult is a part of input sql, can not incr statement.
			// All these sub-sql's need to be rolled back and retried en masse when they conflict in pessimistic mode
			WithDisableIncrStatement().
			WithTxn(proc.GetTxnOperator()).
			WithDatabase(proc.GetSessionInfo().Database).
			WithTimeZone(proc.GetSessionInfo().TimeZone).
			WithAccountID(accountId).
			WithStreaming(stream_chan, error_chan).
			WithCNLabels(proc.GetSessionInfo().CNLabels).
			WithQuerySchedulingIntent(proc.GetSessionInfo().QuerySchedulingIntent).
			WithResolveVariableFunc(proc.GetResolveVariableFunc()).
			WithFrontend(proc.Base.IsFrontend).
			WithStatementOption(sqlproc.StatementOption())
		return exec.Exec(ctx, sql, opts)
	} else {

		sqlctx := sqlproc.SqlCtx

		v, ok := moruntime.ServiceRuntime(sqlctx.GetService()).GetGlobalVariables(moruntime.InternalSQLExecutor)
		if !ok {
			panic("missing lock service")
		}

		accountId := sqlctx.AccountId

		exec := v.(executor.SQLExecutor)
		// SqlCtx is the background entry point (no frontend session) —
		// inherits the default IsFrontend=false (i.e. background).
		opts := executor.Options{}.
			// All runSql and runSqlWithResult is a part of input sql, can not incr statement.
			// All these sub-sql's need to be rolled back and retried en masse when they conflict in pessimistic mode
			WithDisableIncrStatement().
			WithTxn(sqlctx.Txn()).
			WithAccountID(accountId).
			WithStreaming(stream_chan, error_chan).
			WithResolveVariableFunc(sqlctx.GetResolveVariableFunc()).
			WithStatementOption(sqlproc.StatementOption())
		return exec.Exec(ctx, sql, opts)

	}

}

// run SQL in batch mode. Result batches will stored in memory and return once all result batches received.
func RunTxn(sqlproc *SqlProcess, execFunc func(executor.TxnExecutor) error) error {
	if sqlproc.Proc != nil {
		proc := sqlproc.Proc

		v, ok := moruntime.ServiceRuntime(proc.GetService()).GetGlobalVariables(moruntime.InternalSQLExecutor)
		if !ok {
			panic("missing lock service")
		}

		//-------------------------------------------------------
		topContext := proc.GetTopContext()
		accountId, err := defines.GetAccountId(proc.Ctx)
		if err != nil {
			return err
		}
		//-------------------------------------------------------

		exec := v.(executor.SQLExecutor)
		opts := executor.Options{}.
			// All runSql and runSqlWithResult is a part of input sql, can not incr statement.
			// All these sub-sql's need to be rolled back and retried en masse when they conflict in pessimistic mode
			WithDisableIncrStatement().
			WithTxn(proc.GetTxnOperator()).
			WithDatabase(proc.GetSessionInfo().Database).
			WithTimeZone(proc.GetSessionInfo().TimeZone).
			WithAccountID(accountId).
			WithCNLabels(proc.GetSessionInfo().CNLabels).
			WithQuerySchedulingIntent(proc.GetSessionInfo().QuerySchedulingIntent).
			WithResolveVariableFunc(proc.GetResolveVariableFunc()).
			WithFrontend(proc.Base.IsFrontend).
			WithStatementOption(sqlproc.StatementOption())
		return exec.ExecTxn(topContext, execFunc, opts)
	} else {

		sqlctx := sqlproc.SqlCtx
		v, ok := moruntime.ServiceRuntime(sqlctx.GetService()).GetGlobalVariables(moruntime.InternalSQLExecutor)
		if !ok {
			panic("missing lock service")
		}

		accountId := sqlctx.AccountId

		exec := v.(executor.SQLExecutor)
		// SqlCtx is the background entry point (no frontend session) —
		// inherits the default IsFrontend=false (i.e. background).
		opts := executor.Options{}.
			// All runSql and runSqlWithResult is a part of input sql, can not incr statement.
			// All these sub-sql's need to be rolled back and retried en masse when they conflict in pessimistic mode
			WithDisableIncrStatement().
			WithTxn(sqlctx.Txn()).
			WithAccountID(accountId).
			WithStatementOption(sqlproc.StatementOption()).
			WithResolveVariableFunc(sqlctx.GetResolveVariableFunc())
		return exec.ExecTxn(sqlctx.Ctx, execFunc, opts)
	}
}

func GetTxn(
	ctx context.Context,
	cnEngine engine.Engine,
	cnTxnClient client.TxnClient,
	info string,
	txnOptions ...client.TxnOption,
) (client.TxnOperator, error) {
	nowTs := cnEngine.LatestLogtailAppliedTime()
	if latestCommitTS := cnTxnClient.GetLatestCommitTS(); latestCommitTS.Greater(nowTs) {
		// Preserve read-your-writes when the local logtail is behind this CN's
		// latest acknowledged commit. New waits for this timestamp to be applied.
		nowTs = latestCommitTS
	}
	createByOpt := client.WithTxnCreateBy(
		0,
		"",
		info,
		0)
	options := make([]client.TxnOption, 0, len(txnOptions)+1)
	options = append(options, createByOpt)
	options = append(options, txnOptions...)
	op, err := cnTxnClient.New(ctx, nowTs, options...)
	if err != nil {
		if op == nil {
			return nil, err
		}
		cleanupCtx, cancel := context.WithTimeoutCause(context.WithoutCancel(ctx), time.Minute, moerr.NewInternalErrorNoCtx("sql transaction creation rollback timed out"))
		defer cancel()
		return nil, errors.Join(err, op.Rollback(cleanupCtx))
	}
	if op == nil {
		return nil, moerr.NewInternalErrorNoCtx("sql transaction client returned a nil transaction")
	}
	err = cnEngine.New(ctx, op)
	if err != nil {
		cleanupCtx, cancel := context.WithTimeoutCause(context.WithoutCancel(ctx), time.Minute, moerr.NewInternalErrorNoCtx("sql transaction setup rollback timed out"))
		defer cancel()
		return nil, errors.Join(err, op.Rollback(cleanupCtx))
	}
	return op, nil
}

// run SQL with SqlContext
func RunTxnWithSqlContext(ctx context.Context,
	cnEngine engine.Engine,
	cnTxnClient client.TxnClient,
	cnUUID string,
	accountId uint32,
	duration time.Duration,
	resolveVariableFunc func(varName string, isSystemVar, isGlobalVar bool) (interface{}, error),
	cbdata any,
	f func(sqlproc *SqlProcess, data any) error,
	txnOptions ...client.TxnOption) (err error) {

	newctx := context.WithValue(ctx, defines.TenantIDKey{}, accountId)
	newctx, cancel := context.WithTimeout(newctx, duration)
	defer cancel()

	txnOp, err := GetTxn(newctx, cnEngine, cnTxnClient, "runTxnWithSqlContext", txnOptions...)
	if err != nil {
		return err
	}

	sqlproc := NewSqlProcessWithContext(NewSqlContext(newctx, cnUUID, txnOp, accountId, resolveVariableFunc))
	err = f(sqlproc, cbdata)
	return finishTxnWithCleanupContext(accountId, err, txnOp.Commit, txnOp.Rollback)
}

func finishTxnWithCleanupContext(
	accountId uint32,
	err error,
	commit func(context.Context) error,
	rollback func(context.Context) error,
) error {
	cleanupCtx := context.WithValue(context.Background(), defines.TenantIDKey{}, accountId)
	cleanupCtx, cleanupCancel := context.WithTimeout(cleanupCtx, time.Minute)
	defer cleanupCancel()
	if err != nil {
		return errors.Join(err, rollback(cleanupCtx))
	}
	return commit(cleanupCtx)
}
