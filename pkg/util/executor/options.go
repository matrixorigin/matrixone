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
	"context"
	"maps"
	"slices"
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
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	"github.com/matrixorigin/matrixone/pkg/sql/schedule"
	"github.com/matrixorigin/matrixone/pkg/txn/client"
)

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

// WithWaitCommittedLogApplied waits for logtail visibility after the executor
// commits its transaction. A failed wait returns a CommitVisibilityError.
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
	return opts
}

func (opts StatementOption) WithAlterTableCopy(database string, opt *plan.AlterCopyOpt, sourceAutoCols map[int32]string) StatementOption {
	if opt == nil {
		opts.internalInsertOptions = nil
	} else {
		opts.internalInsertOptions = &InternalInsertOptions{
			Purpose: InternalInsertCopy, Database: database, Dedup: opt,
			PreservedAutoCols: slices.Sorted(maps.Values(sourceAutoCols)),
		}
	}
	return opts
}

// WithRepartitionCopy identifies a row copy into a repartition replacement.
// The INSERT planners verify the projection before reusing CHECK admission.
func (opts StatementOption) WithRepartitionCopy(database, source, target string, autoCols []string) StatementOption {
	opts.internalInsertOptions = &InternalInsertOptions{
		Purpose: InternalInsertRepartition, Database: database, RepartitionSource: source,
		RepartitionTarget: target, PreservedAutoCols: autoCols,
	}
	return opts
}

func (opts StatementOption) WithIndexBackfillOpt(database string, opt *plan.AlterCopyOpt) StatementOption {
	if opt == nil {
		opts.internalInsertOptions = nil
	} else {
		opts.internalInsertOptions = &InternalInsertOptions{Purpose: InternalInsertIndexBackfill, Database: database, Dedup: opt}
	}
	return opts
}

// WithCTASPopulation marks the internal INSERT that populates a CREATE TABLE ... AS SELECT target.
func (opts StatementOption) WithCTASPopulation() StatementOption {
	opts.internalInsertOptions = &InternalInsertOptions{Purpose: InternalInsertCTAS}
	return opts
}

func (opts StatementOption) InternalInsertOptions() *InternalInsertOptions {
	return opts.internalInsertOptions
}

func InternalInsertFromContext(ctx context.Context) *InternalInsertOptions {
	if ctx == nil {
		return nil
	}
	opts, _ := ctx.Value(defines.InternalInsertOptionsKey{}).(*InternalInsertOptions)
	return opts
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

func (opts StatementOption) IgnoreForeignKey() bool {
	return opts.ignoreForeignKey
}

func (opts Options) WithDisableTrace() Options {
	opts.txnOpts = append(opts.txnOpts, client.WithDisableTrace(true))
	return opts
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

func (opts Options) WithEnableTrace() Options {
	opts.enableTrace = true
	return opts
}

func (opts Options) EnableTrace() bool {
	return opts.enableTrace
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

// WithCNLabels captures the parent statement's immutable compute-pool selector.
func (opts Options) WithCNLabels(labels map[string]string) Options {
	opts.cnLabels = maps.Clone(labels)
	return opts
}

// CNLabels returns an independently owned selector for a nested compile.
func (opts Options) CNLabels() map[string]string {
	return maps.Clone(opts.cnLabels)
}

// WithQuerySchedulingIntent preserves the parent statement's placement and
// fail-closed policy for nested SQL.
func (opts Options) WithQuerySchedulingIntent(intent schedule.SchedulingIntent) Options {
	opts.querySchedulingIntent = intent
	return opts
}

func (opts Options) QuerySchedulingIntent() schedule.SchedulingIntent {
	return opts.querySchedulingIntent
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
	vec := vector.NewVec(types.T_varchar.ToType())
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

func (opts StatementOption) KeepAutoIncrement() (uint64, uint32) {
	return opts.keepAutoIncrement, opts.keepAutoIncrementEpoch
}

// The original catalog row is gone by the time the replacement is created.
func (opts StatementOption) WithKeepAutoIncrement(tableID uint64, epoch uint32) StatementOption {
	opts.keepAutoIncrement = tableID
	opts.keepAutoIncrementEpoch = epoch
	return opts
}

func (opts StatementOption) InheritedDefaults() map[string]*plan.Default {
	return opts.inheritedDefaults
}

func (opts StatementOption) WithInheritedDefaults(defaults map[string]*plan.Default) StatementOption {
	opts.inheritedDefaults = defaults
	return opts
}

func (opts StatementOption) InheritedTableDefault() *tree.InheritedTableDefault {
	return opts.inheritedTableDefault
}

func (opts StatementOption) WithInheritedTableDefault(tableDefault *tree.InheritedTableDefault) StatementOption {
	opts.inheritedTableDefault = tableDefault
	return opts
}

// PartitionIndexOrder carries the source index definitions for partition schema
// replay. The planner keeps its newly allocated physical tables paired with the
// catalog's logical index order.
func (opts StatementOption) PartitionIndexOrder() []*plan.IndexDef {
	return opts.partitionIndexOrder
}

func (opts StatementOption) WithPartitionIndexOrder(indexes []*plan.IndexDef) StatementOption {
	opts.partitionIndexOrder = indexes
	return opts
}

func (opts StatementOption) InheritedEnumSetTypes() map[string]plan.Type {
	return opts.inheritedEnumSetTypes
}

func (opts StatementOption) WithInheritedEnumSetTypes(domains map[string]plan.Type) StatementOption {
	opts.inheritedEnumSetTypes = domains
	return opts
}

// IndexBackfillSourceID identifies the source of an internally generated
// index backfill or duplicate check. Zero leaves ordinary SQL binding intact.
func (opts StatementOption) IndexBackfillSourceID() uint64 {
	return opts.indexBackfillSourceID
}

func (opts StatementOption) WithIndexBackfillSourceID(tableID uint64) StatementOption {
	opts.indexBackfillSourceID = tableID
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

func (opts StatementOption) WithIgnorePublish() StatementOption {
	opts.ignorePublish = true
	return opts
}

func (opts StatementOption) IgnorePublish() bool {
	return opts.ignorePublish
}

// WithAlterCopyLineageReplacement is used for COPY's source drop after the
// same transaction inserted a live successor and its retention snapshot.
func (opts StatementOption) WithAlterCopyLineageReplacement() StatementOption {
	opts.alterCopyLineageReplacement = true
	return opts
}

func (opts StatementOption) AlterCopyLineageReplacement() bool {
	return opts.alterCopyLineageReplacement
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

// WithSkipIndexTaskRegistration suppresses background tasks for the private
// ALTER COPY replica. The tasks are created on the published replacement.
func (opts StatementOption) WithSkipIndexTaskRegistration() StatementOption {
	opts.skipIndexTaskRegistration = true
	return opts
}

func (opts StatementOption) SkipIndexTaskRegistration() bool {
	return opts.skipIndexTaskRegistration
}

func (opts StatementOption) InheritedChecks() map[string]tree.InheritedSchemaExpr {
	return opts.inheritedChecks
}

func (opts StatementOption) WithInheritedChecks(checks map[string]tree.InheritedSchemaExpr) StatementOption {
	opts.inheritedChecks = checks
	return opts
}

func (opts StatementOption) InheritedGenerated() map[string]tree.InheritedSchemaExpr {
	return opts.inheritedGenerated
}

func (opts StatementOption) WithInheritedGenerated(generated map[string]tree.InheritedSchemaExpr) StatementOption {
	opts.inheritedGenerated = generated
	return opts
}

func (opts StatementOption) InheritedRawUniqueIndexes() map[string]bool {
	return opts.inheritedRawUniqueIndexes
}

func (opts StatementOption) WithInheritedRawUniqueIndexes(raw map[string]bool) StatementOption {
	opts.inheritedRawUniqueIndexes = raw
	return opts
}

func (opts StatementOption) InheritedLegacyBinaryPrefixIndexes() map[string]bool {
	return opts.inheritedLegacyBinaryPrefixIndexes
}

func (opts StatementOption) WithInheritedLegacyBinaryPrefixIndexes(legacy map[string]bool) StatementOption {
	opts.inheritedLegacyBinaryPrefixIndexes = legacy
	return opts
}

// WithGeneratedDecimalReconcile requests a repair-only COPY of a catalog table.
// A consistent table is left in place.
func (opts StatementOption) WithGeneratedDecimalReconcile(cols []string) StatementOption {
	opts.generatedDecimalReconcile = cols
	return opts
}

func (opts StatementOption) GeneratedDecimalReconcile() []string {
	return opts.generatedDecimalReconcile
}

// WithGeneratedDecimalRepairGuard validates operation-wide constraints after a
// locked reconciliation scan detects drift and before COPY starts writing.
func (opts StatementOption) WithGeneratedDecimalRepairGuard(guard func(*plan.AlterTable, map[string]bool) error) StatementOption {
	opts.generatedDecimalRepairGuard = guard
	return opts
}

func (opts StatementOption) GeneratedDecimalRepairGuard() func(*plan.AlterTable, map[string]bool) error {
	return opts.generatedDecimalRepairGuard
}

func (opts StatementOption) WithCatalogCheck(check *CatalogCheck) StatementOption {
	opts.catalogCheck = check
	return opts
}

func (opts StatementOption) CatalogCheck() *CatalogCheck {
	return opts.catalogCheck
}

// WithLowerCaseTableNames overrides parsing for physical catalog identifiers.
func (opts StatementOption) WithLowerCaseTableNames(lower *int64) StatementOption {
	opts.lowerCaseTableNames = lower
	return opts
}

func (opts StatementOption) LowerCaseTableNames() *int64 {
	return opts.lowerCaseTableNames
}
