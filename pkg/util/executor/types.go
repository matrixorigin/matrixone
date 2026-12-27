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
	"fmt"
	"time"

	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/defines"
	"github.com/matrixorigin/matrixone/pkg/pb/api"
	"github.com/matrixorigin/matrixone/pkg/pb/lock"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/pb/timestamp"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	"github.com/matrixorigin/matrixone/pkg/sql/schedule"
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

// CommitVisibilityError reports a durable transaction whose requested logtail
// visibility could not be confirmed. CommitTS can be used to check visibility.
type CommitVisibilityError struct {
	CommitTS timestamp.Timestamp
	Err      error
}

func (e *CommitVisibilityError) Error() string {
	return fmt.Sprintf("transaction already committed at %s, logtail visibility wait failed with %v",
		e.CommitTS.DebugString(), e.Err)
}

func (e *CommitVisibilityError) Unwrap() error {
	return e.Err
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

// InternalInsertPurpose identifies the internal operation that issued an INSERT.
type InternalInsertPurpose uint8

const (
	InternalInsertCopy InternalInsertPurpose = iota + 1
	InternalInsertIndexBackfill
	InternalInsertRepartition
	InternalInsertCTAS
)

type InternalInsertOptions struct {
	Purpose           InternalInsertPurpose
	Database          string
	Dedup             *plan.AlterCopyOpt
	PreservedAutoCols []string // Sorted destination names of inherited auto-increment columns.
	RepartitionSource string
	RepartitionTarget string
	LockedCopyTarget  uint64 // physical COPY target already covered by the session WRITE lock
}

func (o *InternalInsertOptions) DedupFor(database, tableName string) *plan.AlterCopyOpt {
	if o == nil || o.Dedup == nil || o.Database != database || o.Dedup.TargetTableName != tableName {
		return nil
	}
	return o.Dedup
}

// IsCopyTarget identifies the ALTER COPY path that owns index maintenance.
func (o *InternalInsertOptions) IsCopyTarget(database, tableName string) bool {
	return o != nil && o.Purpose == InternalInsertCopy && tableName != "" && o.DedupFor(database, tableName) != nil
}

// IsRepartitionTarget identifies a row-image copy that uses ordinary INSERT index maintenance.
func (o *InternalInsertOptions) IsRepartitionTarget(database, tableName string) bool {
	return o != nil && o.Purpose == InternalInsertRepartition && tableName != "" &&
		o.Database == database && o.RepartitionTarget == tableName
}

// Options execute options.
type Options struct {
	disableIncrStatement    bool
	txnOp                   client.TxnOperator
	database                string
	accountID               uint32
	hasAccountID            bool
	minCommittedTS          timestamp.Timestamp
	innerTxn                bool
	waitCommittedLogApplied bool
	timeZone                *time.Location
	statementOptions        StatementOption
	txnOpts                 []client.TxnOption
	enableTrace             bool
	lower                   *int64
	streaming               bool
	stream_chan             chan Result
	error_chan              chan error
	sql                     string
	forceRebuildPlan        bool
	resolveVariableFunc     func(varName string, isSystemVar, isGlobalVar bool) (interface{}, error)
	adjustTableExtraFunc    func(*api.SchemaExtra) error
	keepTxnAlive            bool
	lockWaitTimeout         time.Duration
	lockWaitTimeoutSet      bool
	cnLabels                map[string]string
	querySchedulingIntent   schedule.SchedulingIntent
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
	waitPolicy   lock.WaitPolicy
	accountId    uint32
	hasAccountID bool
	roleId       uint32
	userId       uint32
	// accountName and roleName carry the trusted session identity for
	// synchronous child SQL.  Numeric account/role overrides above remain
	// catalog execution scope and must not be used as SQL file authority.
	accountName                        string
	roleName                           string
	disableLog                         bool
	ignoreForeignKey                   bool
	ignorePublish                      bool
	ignoreCheckExperimental            bool
	params                             []string
	paramNulls                         []bool
	internalInsertOptions              *InternalInsertOptions
	disableDropAutoIncrement           bool
	keepAutoIncrement                  uint64
	keepAutoIncrementEpoch             uint32
	replacementTable                   defines.TableIdentity
	inheritedTableDefault              *tree.InheritedTableDefault
	partitionIndexOrder                []*plan.IndexDef
	inheritedEnumSetTypes              map[string]plan.Type
	inheritedDefaults                  map[string]*plan.Default
	inheritedChecks                    map[string]tree.InheritedSchemaExpr
	inheritedGenerated                 map[string]tree.InheritedSchemaExpr
	inheritedLegacyBinaryPrefixIndexes map[string]bool
	inheritedRawUniqueIndexes          map[string]bool
	generatedDecimalReconcile          []string
	catalogCheck                       *CatalogCheck
	lowerCaseTableNames                *int64
	indexBackfillSourceID              uint64
	disableLock                        bool
	skipIndexTaskRegistration          bool

	alterCopyLineageReplacement bool
	generatedDecimalRepairGuard func(*plan.AlterTable, map[string]bool) error
}

// CatalogCheck supplies position-bound predicates for an internal consistency scan.
type CatalogCheck struct {
	Columns    []*plan.ColDef
	Predicates []*plan.Expr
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
