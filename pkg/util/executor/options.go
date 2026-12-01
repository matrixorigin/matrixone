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

package executor

import (
	"time"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/defines"
	"github.com/matrixorigin/matrixone/pkg/pb/api"
	"github.com/matrixorigin/matrixone/pkg/pb/lock"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/pb/timestamp"
	"github.com/matrixorigin/matrixone/pkg/pb/txn"
	"github.com/matrixorigin/matrixone/pkg/txn/client"
)

type ParamValue struct {
	// Value is the parameter's value: a native Go value for integer, float
	// and Boolean parameters; for a COM_STMT DECIMAL, the bounded canonical
	// lexeme the protocol scanner produced (the raw packet spelling is
	// decoded once and never kept); otherwise its text.
	Value any
	IsBin bool
	// IsBinaryString is the legacy binary-domain metadata retained for
	// compatibility with callers that have not adopted RuntimeStringDomain.
	IsBinaryString bool
	// IsBinaryProtocol records that the value came from COM_STMT_EXECUTE.
	// It is intentionally separate from IsBin: a VAR_STRING parameter is a
	// binary-protocol value without being a binary string literal.
	IsBinaryProtocol bool
	// SourceType is the logical type of a SQL EXECUTE USING user variable. It
	// is deliberately separate from RuntimeType: SQL parameters are transported
	// through a text vector. Selected functions with runtime-domain-sensitive
	// semantics (including FIELD and variadic extrema) restore this type on the
	// execute-time plan copy; ordinary comparisons retain their established
	// common-type and numeric-prefix contracts.
	SourceType          types.Type
	HasSourceType       bool
	RuntimeStringDomain types.RuntimeStringDomain
	// RuntimeType is the type advertised by the binary-protocol parameter
	// binding.  Prepared plans deliberately keep parameter markers as TEXT
	// while they are cached, so the execute-time copy can use this optional
	// type to rebind overloaded functions and result metadata without mutating
	// the cached plan.
	RuntimeType    types.Type
	HasRuntimeType bool
	// InetNtoaSourceType carries a SQL EXECUTE user's assignment-time domain
	// only for INET_NTOA. It must not participate in generic parameter
	// coercion: a DATE/TIME/JSON user variable is still a text transport value
	// for unrelated arithmetic and comparisons.
	InetNtoaSourceType    types.Type
	HasInetNtoaSourceType bool
	// DirectResultType is the wire-visible DECIMAL domain parsed from the same
	// binary-protocol lexeme as RuntimeType. RuntimeType keeps the normalized
	// numeric-prefix domain used by common-type consumers; a direct result keeps
	// the visible scale when representable and otherwise uses the normalized
	// domain for lexemes whose only excess digits are removable trailing zeroes.
	DirectResultType    types.Type
	HasDirectResultType bool
	// RetainParamRef records that a specialized query plan will be cached and
	// therefore must retain this parameter as runtime provenance even when the
	// parameter itself is unrelated to numeric-prefix specialization.
	RetainParamRef bool
	// EnableNumericPrefix records that the deployment-wide protocol version can
	// execute planner-injected MySQL numeric-prefix casts.  Keep the negotiated
	// capability on each value so execute-time plan specialization does not need
	// to guess a service identity from context.Context.
	EnableNumericPrefix bool
}

// WithDisableIncrStatement disable incr statement
func (opts Options) WithDisableIncrStatement() Options {
	opts.disableIncrStatement = true
	return opts
}

// WithDisableIncrStatement disable incr statement
func (opts StatementOption) WithIgnoreForeignKey() StatementOption {
	opts.ignoreForeignKey = true
	return opts
}

// WithTrustedCheckConstraintNames marks a CREATE that intentionally reuses
// CHECK constraint names inherited from an owned source: the ALTER ... COPY
// replica, partition backing tables, and TRUNCATE's internal recreate. Those
// creates keep the source's logical identity, so Scope.createTable skips the
// schema-wide duplicate-name scan for them. Never set this for user-visible
// CREATE TABLE statements.
func (opts StatementOption) WithTrustedCheckConstraintNames() StatementOption {
	opts.trustedCheckConstraintNames = true
	return opts
}

// WithTrustedForeignKeyLayout marks a CREATE that physically reconstructs an
// owned table unchanged — TRUNCATE's drop-and-recreate, including the
// truncate-optimized unfiltered DELETE — so the planner reinstalls the
// historical foreign-key layout without re-validating it as a newly authored
// constraint (#30282: a legacy SET NULL over a NOT NULL column must stay
// truncatable). Never set this for user-visible CREATE TABLE statements.
func (opts StatementOption) WithTrustedForeignKeyLayout() StatementOption {
	opts.trustedForeignKeyLayout = true
	return opts
}

// WithTxn exec sql in a exists txn
func (opts Options) WithTxn(txnOp client.TxnOperator) Options {
	opts.txnOp = txnOp
	return opts
}

// WithDatabase exec sql in database
func (opts Options) WithDatabase(database string) Options {
	opts.database = database
	return opts
}

// WithIndexMaintenanceSpec supplies provenance for exactly one generated TVF
// statement. It must not be applied to a transaction's arbitrary SQL.
func (opts Options) WithIndexMaintenanceSpec(spec *IndexMaintenanceSpec) Options {
	opts.indexMaintenanceSpec = spec.Clone()
	return opts
}

func (opts Options) IndexMaintenanceSpec() *IndexMaintenanceSpec {
	return opts.indexMaintenanceSpec.Clone()
}

func (opts Options) WithIndexMaintenanceValidator(validator IndexMaintenanceValidator) Options {
	opts.indexMaintenanceValidator = validator
	return opts
}

func (opts Options) IndexMaintenanceValidator() IndexMaintenanceValidator {
	return opts.indexMaintenanceValidator
}

// WithIndexRelationPolicy restricts resolution of every statement in this
// invocation, including statements executed by an ExecTxn callback.
func (opts Options) WithIndexRelationPolicy(policy *IndexRelationPolicy) Options {
	opts.indexRelationPolicy = policy.Clone()
	return opts
}

func (opts Options) IndexRelationPolicy() *IndexRelationPolicy {
	return opts.indexRelationPolicy.Clone()
}

// WithAccountID execute sql in account
func (opts Options) WithAccountID(accountID uint32) Options {
	opts.accountID = accountID
	opts.hasAccountID = true
	return opts
}

func (opts Options) WithTimeZone(timeZone *time.Location) Options {
	opts.timeZone = timeZone
	return opts
}

// WithMinCommittedTS use minCommittedTS to exec sql. It will set txn's snapshot to
// minCommittedTS+1, so the txn can see the data which committed at minCommittedTS.
// It's not work if txn operator is set.
func (opts Options) WithMinCommittedTS(ts timestamp.Timestamp) Options {
	opts.minCommittedTS = ts
	return opts
}

// WithWaitCommittedLogApplied if set, the executor will wait all committed log applied
// for the txn.
func (opts Options) WithWaitCommittedLogApplied() Options {
	opts.waitCommittedLogApplied = true
	return opts
}

// Database returns default database
func (opts Options) Database() string {
	return opts.database
}

// AccountID returns account id
func (opts Options) AccountID() uint32 {
	return opts.accountID
}

// HasAccountID returns true if account is set
func (opts Options) HasAccountID() bool {
	return opts.hasAccountID
}

// MinCommittedTS returns min committed ts
func (opts Options) MinCommittedTS() timestamp.Timestamp {
	return opts.minCommittedTS
}

// WaitCommittedLogApplied return true means need wait committed log applied in current cn.
func (opts Options) WaitCommittedLogApplied() bool {
	return opts.waitCommittedLogApplied
}

// HasExistsTxn return true if a exists txn is set
func (opts Options) HasExistsTxn() bool {
	return opts.txnOp != nil
}

// ExistsTxn return true if the txn is a exists txn which is not create by executor
func (opts Options) ExistsTxn() bool {
	return !opts.innerTxn
}

// SetupNewTxn setup new txn
func (opts Options) SetupNewTxn(txnOp client.TxnOperator) Options {
	opts.txnOp = txnOp
	opts.innerTxn = true
	return opts
}

// Txn returns the txn operator
func (opts Options) Txn() client.TxnOperator {
	return opts.txnOp
}

// DisableIncrStatement returns the txn operator need incr a new input statement
func (opts Options) DisableIncrStatement() bool {
	return opts.disableIncrStatement
}

// GetTimeZone return the time zone of original session
func (opts Options) GetTimeZone() *time.Location {
	l := opts.timeZone
	if l == nil {
		return time.Local
	}
	return l
}

// WithStatementOption set statement option
func (opts Options) WithStatementOption(statementOption StatementOption) Options {
	opts.statementOptions = statementOption
	return opts
}

// StatementOption returns statement options
func (opts Options) StatementOption() StatementOption {
	return opts.statementOptions
}

// WithWaitPolicy set wait policy for current statement
func (opts StatementOption) WithWaitPolicy(waitPolicy lock.WaitPolicy) StatementOption {
	opts.waitPolicy = waitPolicy
	return opts
}

// WaitPolicy returns the wait policy for current statement
func (opts StatementOption) WaitPolicy() lock.WaitPolicy {
	return opts.waitPolicy
}

// WithAccountID execute sql in account
func (opts StatementOption) WithAccountID(accountID uint32) StatementOption {
	opts.accountId = accountID
	opts.hasAccountID = true
	opts.requireTenantCatalog = false
	return opts
}

// WithTenantCatalog executes against an existing account whose catalog must
// be available on this CN even if the account has never logged in here.
func (opts StatementOption) WithTenantCatalog(accountID uint32) StatementOption {
	opts = opts.WithAccountID(accountID)
	opts.requireTenantCatalog = accountID != 0
	return opts
}

func (opts StatementOption) RequiresTenantCatalog() bool {
	return opts.requireTenantCatalog
}

func (opts StatementOption) WithAlterCopyOpt(opt *plan.AlterCopyOpt) StatementOption {
	opts.alterCopyOpt = opt
	return opts
}

func (opts StatementOption) AlterCopyDedupOpt() *plan.AlterCopyOpt {
	return opts.alterCopyOpt
}

// WithPrePipelineLockTable requests an Exclusive table-range lock before an
// internal INSERT starts. The caller must own the newly created physical target
// in the same transaction. This requests normal lock acquisition; it does not
// assert that the lock is already held or disable locking. Zero means no request.
func (opts StatementOption) WithPrePipelineLockTable(tableID uint64) StatementOption {
	opts.prePipelineLockTableID = tableID
	return opts
}

func (opts StatementOption) PrePipelineLockTable() uint64 {
	return opts.prePipelineLockTableID
}

func (opts StatementOption) AccountID() uint32 {
	return opts.accountId
}

func (opts StatementOption) HasAccountID() bool {
	return opts.hasAccountID
}

func (opts StatementOption) WithRoleID(roleID uint32) StatementOption {
	opts.roleId = roleID
	return opts
}

func (opts StatementOption) RoleID() uint32 {
	return opts.roleId
}

func (opts StatementOption) HasRoleID() bool {
	return opts.roleId > 0
}

// WithSessionIdentity carries the already-authenticated session names into a
// synchronous child SQL process.  It is intentionally separate from the
// numeric account/role overrides, which are used for catalog execution scope.
func (opts StatementOption) WithSessionIdentity(accountName, roleName string) StatementOption {
	opts.accountName = accountName
	opts.roleName = roleName
	return opts
}

func (opts StatementOption) SessionIdentity() (accountName, roleName string) {
	return opts.accountName, opts.roleName
}

// WithSessionUser propagates the authenticated user name to child SQL.
func (opts StatementOption) WithSessionUser(userName string) StatementOption {
	opts.userName = userName
	return opts
}

func (opts StatementOption) SessionUser() string { return opts.userName }

func (opts StatementOption) WithUserID(userID uint32) StatementOption {
	opts.userId = userID
	return opts
}

func (opts StatementOption) UserID() uint32 {
	return opts.userId
}

func (opts StatementOption) HasUserID() bool {
	return opts.userId > 0
}

func (opts StatementOption) WithDisableLog() StatementOption {
	opts.disableLog = true
	return opts
}

func (opts StatementOption) DisableLog() bool {
	return opts.disableLog
}

// WithMaxResultBytes limits the logical vector payload retained by one
// statement. Zero leaves the result unlimited. The estimate excludes allocator
// capacity, NULL/grouping bitmaps, and the plan and producer's memory.
func (opts StatementOption) WithMaxResultBytes(limit uint64) StatementOption {
	opts.maxResultBytes = limit
	return opts
}

func (opts StatementOption) MaxResultBytes() uint64 {
	return opts.maxResultBytes
}

// WithMoColumnsUpdate allows an internal metadata upgrade to rewrite the
// redundant columns-table fields without opening mo_columns to ordinary DML.
func (opts StatementOption) WithMoColumnsUpdate() StatementOption {
	opts.allowMoColumnsUpdate = true
	return opts
}

func (opts StatementOption) AllowMoColumnsUpdate() bool {
	return opts.allowMoColumnsUpdate
}

// WithOptimizerHints sets a per-statement optimizer_hints string (same comma-separated
// key=value format as the global optimizer_hints variable). The internal SQL executor
// bridges it onto the execution context and the planner's parseOptimizeHints applies it
// on top of the global, so a single internal statement can override optimizer behavior
// (e.g. applyIndices=1) without touching the process-wide global.
func (opts StatementOption) WithOptimizerHints(hints string) StatementOption {
	opts.optimizerHints = hints
	return opts
}

func (opts StatementOption) OptimizerHints() string {
	return opts.optimizerHints
}

func (opts StatementOption) IgnoreForeignKey() bool {
	return opts.ignoreForeignKey
}

// TrustedCheckConstraintNames reports whether the internal CREATE keeps CHECK
// names inherited from an owned source, without a 3822 sibling name scan.
func (opts StatementOption) TrustedCheckConstraintNames() bool {
	return opts.trustedCheckConstraintNames
}

// TrustedForeignKeyLayout reports whether the internal CREATE physically
// reconstructs an owned table unchanged, keeping its historical foreign-key
// layout out of newly-authored-constraint validation (#30282).
func (opts StatementOption) TrustedForeignKeyLayout() bool {
	return opts.trustedForeignKeyLayout
}

func (opts Options) WithDisableWaitPaused() Options {
	opts.txnOpts = append(opts.txnOpts, client.WithDisableWaitPaused())
	return opts
}

func (opts Options) WithUserTxn() Options {
	opts.txnOpts = append(opts.txnOpts, client.WithUserTxn())
	return opts
}

func (opts Options) ExtraTxnOptions() []client.TxnOption {
	return opts.txnOpts
}

// WithAuthorizationSnapshot borrows a live statement admission for an
// independent read-only SI transaction. ExecTxn retains transaction cleanup;
// the statement owner, not the executor, ends the admission.
func (opts Options) WithAuthorizationSnapshot(admission *client.SnapshotAdmission) Options {
	opts.txnOpts = append(opts.txnOpts, client.WithAuthorizationSnapshot(admission))
	return opts
}

// WithTxnIsolation overrides the runtime default for a newly created
// internal transaction.
func (opts Options) WithTxnIsolation(isolation txn.TxnIsolation) Options {
	opts.txnIsolation = isolation
	opts.txnIsolationSet = true
	opts.txnOpts = append(opts.txnOpts, client.WithTxnIsolation(isolation))
	return opts
}

// HasTxnIsolation reports whether this execution explicitly supplied an
// isolation level for a newly created internal transaction.
func (opts Options) HasTxnIsolation() bool {
	return opts.txnIsolationSet
}

// TxnIsolation returns the explicitly supplied transaction isolation level.
func (opts Options) TxnIsolation() txn.TxnIsolation {
	return opts.txnIsolation
}

// WithTxnMode overrides the runtime default for a newly created internal
// transaction.
func (opts Options) WithTxnMode(mode txn.TxnMode) Options {
	opts.txnMode = mode
	opts.txnModeSet = true
	opts.txnOpts = append(opts.txnOpts, client.WithTxnMode(mode))
	return opts
}

// HasTxnMode reports whether this execution explicitly supplied a transaction
// mode for a newly created internal transaction.
func (opts Options) HasTxnMode() bool {
	return opts.txnModeSet
}

// TxnMode returns the explicitly supplied transaction mode.
func (opts Options) TxnMode() txn.TxnMode {
	return opts.txnMode
}

// WithLockWaitTimeout sets a per-execution lock wait budget. It is propagated
// both to newly created transactions and to the process used by an existing
// transaction, so background execution can override the global default
// resolver without changing other sessions.
func (opts Options) WithLockWaitTimeout(timeout time.Duration) Options {
	opts.lockWaitTimeout = timeout
	opts.lockWaitTimeoutSet = true
	// Txn options are applied in append order. Always append, including for
	// zero, so a later WithLockWaitTimeout(0) intentionally clears an earlier
	// value instead of leaving the first option effective.
	opts.txnOpts = append(opts.txnOpts, client.WithTxnLockWaitTimeout(timeout))
	return opts
}

// HasLockWaitTimeout reports whether this execution explicitly supplied a lock
// wait budget. A zero value is still explicit: it clears a previously supplied
// value and lets timeout resolution fall back without reusing a stale txn value.
func (opts Options) HasLockWaitTimeout() bool {
	return opts.lockWaitTimeoutSet
}

// LockWaitTimeout returns the per-execution lock wait budget. Callers should
// check HasLockWaitTimeout before treating a zero value as an explicit budget.
func (opts Options) LockWaitTimeout() time.Duration {
	return opts.lockWaitTimeout
}

func (opts Options) WithLowerCaseTableNames(lower *int64) Options {
	opts.lower = lower
	return opts
}

func (opts Options) WithSQL(sql string) Options {
	opts.sql = sql
	return opts
}

func (opts Options) WithKeepTxnAlive() Options {
	opts.keepTxnAlive = true
	return opts
}

func (opts Options) KeepTxnAlive() bool {
	return opts.keepTxnAlive
}

func (opts Options) SQL() string {
	return opts.sql
}

func (opts Options) LowerCaseTableNames() int64 {
	if opts.lower != nil {
		return *opts.lower
	}
	return 1
}

func (opts Options) WithStreaming(stream_chan chan Result, error_chan chan error) Options {
	opts.stream_chan = stream_chan
	opts.error_chan = error_chan
	opts.streaming = true
	return opts
}

func (opts Options) Streaming() (chan Result, chan error, bool) {
	return opts.stream_chan, opts.error_chan, opts.streaming
}

func (opts Options) WithResolveVariableFunc(fn func(varName string, isSystemVar, isGlobalVar bool) (interface{}, error)) Options {
	opts.resolveVariableFunc = fn
	return opts
}

func (opts Options) ResolveVariableFunc() func(varName string, isSystemVar, isGlobalVar bool) (interface{}, error) {
	return opts.resolveVariableFunc
}

// WithFrontend marks the SQL execution as a frontend session-bound
// invocation (b=true) versus a background / internal one (b=false).
// Consumed by pkg/sql/compile/sql_executor.go's NewTopProcess which
// sets proc.Base.IsFrontend = opts.IsFrontend().
//
// The default — `executor.Options{}` with no setter — is background
// (IsFrontend()=false). Frontend code that uses the internal SQL
// executor for session-bound queries opts in by calling
// WithFrontend(true). Background callers (idxcron, ProcessInitSQL,
// bootstrap, cron tasks, task service, …) don't need to call this —
// they inherit the default.
//
// Takes a bool (rather than a no-arg setter) so callers that wrap an
// existing proc and re-invoke the executor can carry the flag forward
// via opts.WithFrontend(proc.Base.IsFrontend) — same shape as
// WithResolveVariableFunc(proc.GetResolveVariableFunc()).
func (opts Options) WithFrontend(b bool) Options {
	opts.isFrontend = b
	return opts
}

func (opts Options) IsFrontend() bool {
	return opts.isFrontend
}

func (opts StatementOption) HasParams() bool {
	return len(opts.params) > 0
}

func (opts StatementOption) Params(
	mp *mpool.MPool,
) (*vector.Vector, error) {
	nulls := opts.paramNulls
	if len(nulls) != 0 && len(nulls) != len(opts.params) {
		return nil, moerr.NewInvalidInputNoCtx("parameter NULL bitmap length mismatch")
	}
	if len(nulls) == 0 {
		nulls = make([]bool, len(opts.params))
	}
	// The complete parameter batch is known here. Reserve its varlen area
	// once; growing it per 64 KiB chunk otherwise repeatedly copies megabytes.
	areaSize := 0
	for i, value := range opts.params {
		if !nulls[i] && len(value) > types.VarlenaInlineSize {
			if int64(len(value)) > mpool.MaxAllocationSize()-int64(areaSize) {
				return nil, moerr.NewInvalidInputNoCtx("parameter values exceed allocator limit")
			}
			areaSize += len(value)
		}
	}
	vec := vector.NewVec(types.T_varchar.ToType(), mp)
	if err := vec.PreExtendWithArea(len(opts.params), areaSize, mp); err != nil {
		vec.Free(mp)
		return nil, err
	}
	if err := vector.AppendStringList(
		vec,
		opts.params,
		nulls,
		mp,
	); err != nil {
		vec.Free(mp)
		return nil, err
	}
	return vec, nil
}

func (opts StatementOption) WithParams(
	values []string,
) StatementOption {
	opts.params = values
	opts.paramNulls = nil
	return opts
}

func (opts StatementOption) WithParamsAndNulls(
	values []string,
	nulls []bool,
) StatementOption {
	opts.params = values
	opts.paramNulls = nulls
	return opts
}

// WithPreparedParamValues preserves the SQL source domain of parameters
// passed through an internal statement, such as CTAS's follow-up INSERT.
// Values remain transported by WithParamsAndNulls; this metadata only informs
// execute-time plan specialization.
func (opts StatementOption) WithPreparedParamValues(values []ParamValue) StatementOption {
	opts.preparedParamValues = append([]ParamValue(nil), values...)
	return opts
}

func (opts StatementOption) PreparedParamValues() []ParamValue {
	return opts.preparedParamValues
}

func (opts Options) WithForceRebuildPlan() Options {
	opts.forceRebuildPlan = true
	return opts
}

func (opts Options) ForceRebuildPlan() bool {
	return opts.forceRebuildPlan
}

func (opts Options) WithAdjustTableExtraFunc(
	fn func(*api.SchemaExtra) error,
) Options {
	opts.adjustTableExtraFunc = fn
	return opts
}

func (opts Options) AdjustTableExtraFunc() func(*api.SchemaExtra) error {
	if opts.adjustTableExtraFunc == nil {
		return func(*api.SchemaExtra) error { return nil }
	}
	return opts.adjustTableExtraFunc
}

func (opts StatementOption) DisableDropIncrStatement() bool {
	return opts.disableDropAutoIncrement
}

func (opts StatementOption) WithDisableDropIncrStatement() StatementOption {
	opts.disableDropAutoIncrement = true
	return opts
}

// WithSkipDataBranchReclaim leaves branch metadata intact for an internal
// replacement DROP. The replacement path must publish its successor edge and
// then invoke the shared reclaim routine itself in the same transaction.
func (opts StatementOption) WithSkipDataBranchReclaim() StatementOption {
	opts.skipDataBranchReclaim = true
	return opts
}

func (opts StatementOption) SkipDataBranchReclaim() bool {
	return opts.skipDataBranchReclaim
}

func (opts StatementOption) KeepAutoIncrement() uint64 {
	return opts.keepAutoIncrement
}

func (opts StatementOption) WithKeepAutoIncrement(keep uint64) StatementOption {
	opts.keepAutoIncrement = keep
	return opts
}

// WithReplacementTable identifies the existing table an internal DDL statement is rebuilding.
func (opts StatementOption) WithReplacementTable(table defines.TableIdentity) StatementOption {
	opts.replacementTable = table
	return opts
}

func (opts StatementOption) ReplacementTable() defines.TableIdentity {
	return opts.replacementTable
}

func (opts StatementOption) KeepLogicalId() uint64 {
	return opts.keepLogicalId
}

func (opts StatementOption) WithKeepLogicalId(keep uint64) StatementOption {
	opts.keepLogicalId = keep
	return opts
}

// KeepRelKind returns the mo_tables.relkind the statement must stamp on the table it
// creates, and whether one was supplied. Empty string is a meaningful value (it is what
// a hidden table carries), so the presence flag is separate.
func (opts StatementOption) KeepRelKind() (string, bool) {
	return opts.keepRelKind, opts.hasKeepRelKind
}

// WithKeepRelKind carries a table's existing relkind onto a replica created by
// regenerated DDL. ALTER TABLE ... COPY rebuilds the table from constructCreateTableSQL,
// which cannot express relkind, so without this the replica silently takes the kind
// buildCreateTable computes from its name -- losing hnsw_meta / cagra_meta / ivfpq_meta /
// ftv2_meta / fulltext / 'i' and un-hiding the table from every relkind-keyed filter.
func (opts StatementOption) WithKeepRelKind(kind string) StatementOption {
	opts.keepRelKind = kind
	opts.hasKeepRelKind = true
	return opts
}

func (opts StatementOption) WithSkipIndexTaskRegistration() StatementOption {
	opts.skipIndexTaskRegistration = true
	return opts
}

func (opts StatementOption) SkipIndexTaskRegistration() bool {
	return opts.skipIndexTaskRegistration
}

func (opts StatementOption) WithIgnorePublish() StatementOption {
	opts.ignorePublish = true
	return opts
}

func (opts StatementOption) IgnorePublish() bool {
	return opts.ignorePublish
}

func (opts StatementOption) WithIgnoreCheckExperimental() StatementOption {
	opts.ignoreCheckExperimental = true
	return opts
}

func (opts StatementOption) IgnoreCheckExperimental() bool {
	return opts.ignoreCheckExperimental
}

func (opts StatementOption) WithDisableLock() StatementOption {
	opts.disableLock = true
	return opts
}

func (opts StatementOption) DisableLock() bool {
	return opts.disableLock
}
