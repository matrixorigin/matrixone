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
	"time"

	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/defines"
	"github.com/matrixorigin/matrixone/pkg/pb/api"
	"github.com/matrixorigin/matrixone/pkg/pb/lock"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/pb/timestamp"
	"github.com/matrixorigin/matrixone/pkg/pb/txn"
	"github.com/matrixorigin/matrixone/pkg/txn/client"
)

// SQLExecutor is used to execute internal sql. All internal requirements for writing
// data should be done using the internal sql executor, otherwise pessimistic transactions
// may not work.
type SQLExecutor interface {
	// Exec exec a sql in a exists txn.
	Exec(ctx context.Context, sql string, opts Options) (Result, error)
	// ExecTxn executor sql in a txn. execFunc can use TxnExecutor to exec multiple sql
	// in a transaction.
	ExecTxn(ctx context.Context, execFunc func(txn TxnExecutor) error, opts Options) error
}

// IndexViewBindingExecutor is a private bind-only operation used to inspect an
// already-resolved view before index maintenance. The result is never run.
type IndexViewBindingExecutor interface {
	BindIndexMaintenanceView(ctx context.Context, sql string, opts Options) error
}

// TxnExecutor exec all sql in a transaction.
type TxnExecutor interface {
	Use(db string)
	LockTable(table string) error
	// NOTE: If you specify `AccoundId` in `StatementOption`, sql will be executed under that tenant.
	// If not specified, it will be executed under the system tenant by default.
	Exec(sql string, options StatementOption) (Result, error)
	Txn() client.TxnOperator
}

// Options execute options.
type Options struct {
	indexMaintenanceSpec      *IndexMaintenanceSpec
	indexMaintenanceValidator IndexMaintenanceValidator
	indexRelationPolicy       *IndexRelationPolicy
	disableIncrStatement      bool
	txnOp                     client.TxnOperator
	database                  string
	accountID                 uint32
	hasAccountID              bool
	minCommittedTS            timestamp.Timestamp
	innerTxn                  bool
	waitCommittedLogApplied   bool
	timeZone                  *time.Location
	statementOptions          StatementOption
	txnOpts                   []client.TxnOption
	lower                     *int64
	streaming                 bool
	stream_chan               chan Result
	error_chan                chan error
	sql                       string
	forceRebuildPlan          bool
	resolveVariableFunc       func(varName string, isSystemVar, isGlobalVar bool) (interface{}, error)
	adjustTableExtraFunc      func(*api.SchemaExtra) error
	keepTxnAlive              bool
	lockWaitTimeout           time.Duration
	lockWaitTimeoutSet        bool
	txnIsolation              txn.TxnIsolation
	txnIsolationSet           bool
	txnMode                   txn.TxnMode
	txnModeSet                bool
	// isFrontend records whether the caller is a frontend
	// session-bound invocation. Go zero value (false) means
	// background: every caller of the internal SQL executor is
	// treated as background by default. Frontend opts in via
	// WithFrontend(true) at the two proc-construction sites that
	// bind a session's resolver — mysql client query handler and
	// the in-frontend back_exec. See
	// pkg/util/executor/options.go::WithFrontend.
	isFrontend bool
}

// StatementOption statement execute option.
type StatementOption struct {
	waitPolicy           lock.WaitPolicy
	accountId            uint32
	hasAccountID         bool
	requireTenantCatalog bool
	roleId               uint32
	userId               uint32
	// accountName and roleName carry the trusted session identity for
	// synchronous child SQL.  Numeric account/role overrides above remain
	// catalog execution scope and must not be used as SQL file authority.
	accountName               string
	roleName                  string
	userName                  string
	disableLog                bool
	ignoreForeignKey          bool
	ignorePublish             bool
	ignoreCheckExperimental   bool
	params                    []string
	paramNulls                []bool
	preparedParamValues       []ParamValue
	alterCopyOpt              *plan.AlterCopyOpt
	prePipelineLockTableID    uint64
	disableDropAutoIncrement  bool
	skipDataBranchReclaim     bool
	keepAutoIncrement         uint64
	replacementTable          defines.TableIdentity
	keepLogicalId             uint64
	keepRelKind               string
	hasKeepRelKind            bool
	skipIndexTaskRegistration bool
	disableLock               bool
	allowMoColumnsUpdate      bool
	optimizerHints            string
	maxResultBytes            uint64
	// trustedCheckConstraintNames lets an internal CREATE keep CHECK names it
	// inherited from an owned source (ALTER ... COPY replica, partition backing
	// table, TRUNCATE recreate) instead of tripping the 3822 sibling scan.
	trustedCheckConstraintNames bool
	// trustedForeignKeyLayout lets an internal CREATE that physically
	// reconstructs an owned table unchanged (TRUNCATE / truncate-optimized
	// DELETE recreate) reinstall the historical foreign-key layout without
	// re-validation as a newly authored constraint (#30282).
	trustedForeignKeyLayout bool
}

// Result exec sql result
type Result struct {
	LastInsertID uint64
	AffectedRows uint64
	Batches      []*batch.Batch
	Mp           *mpool.MPool
	LogicalPlan  *plan.Query
}

// NewResult create result
func NewResult(mp *mpool.MPool) Result {
	return Result{Mp: mp}
}
