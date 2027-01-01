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

package compile

import (
	"context"
	"sync"
	"sync/atomic"
	"time"

	"github.com/google/uuid"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	moruntime "github.com/matrixorigin/matrixone/pkg/common/runtime"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/defines"
	icebergapi "github.com/matrixorigin/matrixone/pkg/iceberg/api"
	"github.com/matrixorigin/matrixone/pkg/pb/api"
	"github.com/matrixorigin/matrixone/pkg/pb/pipeline"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/pb/timestamp"
	"github.com/matrixorigin/matrixone/pkg/perfcounter"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/lookupjoin"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/productl2"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/runtimefilter"
	"github.com/matrixorigin/matrixone/pkg/sql/internal/materialized"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	plan2 "github.com/matrixorigin/matrixone/pkg/sql/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/schedule"
	"github.com/matrixorigin/matrixone/pkg/txn/client"
	"github.com/matrixorigin/matrixone/pkg/util"
	"github.com/matrixorigin/matrixone/pkg/util/executor"
	"github.com/matrixorigin/matrixone/pkg/vm"
	"github.com/matrixorigin/matrixone/pkg/vm/engine"
	"github.com/matrixorigin/matrixone/pkg/vm/message"
	pipeline2 "github.com/matrixorigin/matrixone/pkg/vm/pipeline"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
)

type (
	TxnOperator = client.TxnOperator
)

type magicType int

// type of scope
const (
	Merge magicType = iota
	Normal
	Remote
	CreateDatabase
	CreateTable
	CreatePitr
	CreateCDC
	CreateView
	RefreshMaterializedView
	CreateIndex
	DropDatabase
	DropTable
	DropPitr
	DropCDC
	DropIndex
	TruncateTable
	AlterView
	AlterTable
	RenameTable
	MergeInsert
	MergeDelete
	CreateSequence
	DropSequence
	AlterSequence
	Replace
	TableClone
	AlterDatabase
)

func (m magicType) String() string {
	switch m {
	case Merge:
		return "Merge"
	case Normal:
		return "Normal"
	case Remote:
		return "Remote"
	case CreateDatabase:
		return "CreateDatabase"
	case AlterDatabase:
		return "AlterDatabase"
	case CreateTable:
		return "CreateTable"
	case CreateView:
		return "CreateView"
	case RefreshMaterializedView:
		return "RefreshMaterializedView"
	case CreateIndex:
		return "CreateIndex"
	case DropDatabase:
		return "DropDatabase"
	case DropTable:
		return "DropTable"
	case DropIndex:
		return "DropIndex"
	case TruncateTable:
		return "TruncateTable"
	case AlterView:
		return "AlterView"
	case AlterTable:
		return "AlterTable"
	case MergeInsert:
		return "MergeInsert"
	case MergeDelete:
		return "MergeDelete"
	case CreateSequence:
		return "CreateSequence"
	case DropSequence:
		return "DropSequence"
	case AlterSequence:
		return "AlterSequence"
	case Replace:
		return "Replace"
	default:
		return "Unknown"
	}
}

// Source contains information of a relation which will be used in execution.
type Source struct {
	// markGuard exists only on a locally compiled, non-serialized scan.
	markGuard *markScanGuard
	isConst   bool

	PushdownId      uint64
	PushdownAddr    string
	SchemaName      string
	RelationName    string
	Attributes      []string
	R               engine.Reader
	Rel             engine.Relation
	FilterExpr      *plan.Expr   // todo: change this to []*plan.Expr,  is FilterList + RuntimeFilter
	FilterList      []*plan.Expr //from node.FilterList, use for reader
	BlockFilterList []*plan.Expr //from node.BlockFilterList, use for range
	// nil means not initialized; non-nil empty means this execution admitted no block filters.
	remoteBlockFilters []*plan.Expr
	allowReplayFilter  bool
	markKeyRuns        bool // request leading key completeness from the engine
	witness            *plan2.WitnessPlan
	node               *plan.Node
	// indexSearchScanTemplate retains the immutable prepared-plan expressions.
	// Each execution folds a fresh copy into node.IndexSearchScan.
	indexSearchScanTemplate *plan.IndexSearchScan
	TableDef                *plan.TableDef
	Timestamp               timestamp.Timestamp
	AccountId               *plan.PubInfo

	RuntimeFilterSpecs []*plan.RuntimeFilterSpec
	OrderBy            []*plan.OrderBySpec // for ordered scan

	IndexReaderParam *plan.IndexReaderParam

	RecvMsgList           []plan.MsgHeader
	MembershipFilterBytes []byte
}

// A scalar reader cap on a filtered scan is valid only after qualification.
func (s *Source) readerIndexParam() *plan.IndexReaderParam {
	p := s.IndexReaderParam
	if p != nil && len(p.OrderBy) > 0 && p.OrderBy[0].GetExpr().GetCol() != nil &&
		(len(s.RuntimeFilterSpecs) != 0 || len(s.node.GetFilterList()) != 0 && s.FilterExpr == nil) {
		return nil
	}
	return p
}

// Col is the information of attribute
type Col struct {
	Typ  types.T
	Name string
}

// Scope is the output of the compile process.
// Each sql will be compiled to one or more execution unit scopes.
type Scope struct {
	// Magic specifies the type of Scope.
	// 0 -  execution unit for reading data.
	// 1 -  execution unit for processing intermediate results.
	// 2 -  execution unit that requires remote call.
	Magic magicType

	// IsEnd means the pipeline is end
	IsEnd bool

	// IsRemote means the pipeline is remote
	IsRemote bool

	// IsLoad means the pipeline is load
	IsLoad bool

	// IsTbFunc means the leaf op of pipeline is tablefunction, tablefunction is src op
	IsTbFunc bool

	HasPartialResults bool
	// StarCountOnly: when true, aggOptimize took the single-starcount fast path.
	// buildReaders should return EmptyReaders and no data should flow.
	StarCountOnly bool

	Plan *plan.Plan
	// DataSource stores information about data source.
	DataSource *Source
	// PreScopes contains children of this scope will inherit and execute.
	PreScopes []*Scope
	// A local full build requested only if the recursive lookup switches.
	lookupBuild *lookupjoin.LookupJoin
	// LazyPreScopes makes a UNION ALL merge scope start its branch scopes in
	// order. The union operator activates the next branch only after the current
	// branch receiver is exhausted, so an outer LIMIT can leave later branches
	// completely unstarted.
	LazyPreScopes bool
	// hiveCatalogWaves identifies lazy branches containing Hive file tasks.
	hiveCatalogWaves bool
	// lazyRemote* pins one activated lazy branch to its own remote allocation
	// generation. Deferred branches must not register or inflate this topology.
	lazyRemoteFragmentCounts map[string]uint32
	lazyRemoteExecutionID    uuid.UUID
	// ConcurrentPreScopes forces producer/consumer concurrency for runtime
	// scope trees whose bounded receiver channels would deadlock under the TP
	// query's sequential fast path.
	ConcurrentPreScopes bool
	// parallelGenerations are execution-created scope trees retained only so
	// post-run physical-plan analysis can observe their real DOP and stats.
	// Compile.Reset releases the previous execution's trees before the template
	// is reused; otherwise prepared executions would append and execute every
	// prior generation again.
	parallelGenerations []*Scope
	// NodeInfo contains the information about the remote node.
	NodeInfo engine.Node
	// TxnOffset represents the transaction's write offset, specifying the starting position for reading data.
	TxnOffset int
	// Instructions contains command list of this scope.
	// Instructions vm.Instructions
	RootOp vm.Operator
	// Proc contains the execution context.
	Proc *process.Process

	ScopeAnalyzer *ScopeAnalyzer
	// roleRuleRenameAdmissionChecked certifies that a complete RENAME TABLE
	// batch passed admission before any child rename mutates catalog state.
	roleRuleRenameAdmissionChecked bool
	// renamedEvolvedTarget records an evolved table renamed by alterTableInplace
	// so doAlterTable / RenameTable verifies I1 after all D/T/physical locks.
	renamedEvolvedTarget *SchemaEvolutionTarget
	// renamedEvolvedBatch collects evolved targets across a multi-table
	// RENAME TABLE statement so A is acquired once after all child renames.
	renamedEvolvedBatch *[]SchemaEvolutionTarget

	// resourceExecutedLocally distinguishes a planned remote scope that fell
	// back to MergeRun from a scope that was actually dispatched. It is
	// execution-local state and must be cleared before scope reuse.
	resourceExecutedLocally bool

	// buildFailed is set by MergeRun when a join build of the scope failed, or
	// one below a pre-scope that it reads.
	buildFailed bool

	// Immutable per-compilation / per-parallel-derivation flags for recursive
	// producer isolation and single-stream FIFO prefix preservation.
	recursiveProducer           *recursiveGroup
	preserveParentPrefixOnError bool

	RemoteReceivRegInfos []RemoteReceivRegInfo
	// Describes optional join domains owned entirely by this remote fragment.
	// Live LocalDomain pointers are never sent over the wire.
	localJoinDomains []*pipeline.LocalJoinDomain
}

// ipAddrMatch returns true if the scope should run on the local CN. Historically
// an empty scope address means local; non-empty malformed addresses must not be
// silently treated as local.
func (s *Scope) ipAddrMatch(local string) bool {
	if len(s.NodeInfo.Addr) == 0 {
		return true
	}
	if len(local) == 0 {
		return false
	}
	return sameExecutionAddr(s.NodeInfo.Addr, local)
}

// holdAnyCannotRemoteOperator returns error message
// if this pipeline holds any operator that cannot send to a remote node for running.
//
// For now,
// we are only not support to run recursiveCTE on remote node.
// so we do a quick check here.
// If more operators need to be rejected in the future, please use recursion honestly to check each operator.
func (s *Scope) holdAnyCannotRemoteOperator() error {
	if _, isCTE := pipeline2.IsCtePipelineAtLoop(s.RootOp); isCTE {
		return moerr.NewInternalErrorNoCtx("remote running of cyclic CTE is not supported.")
	}

	for _, pre := range s.PreScopes {
		if err := pre.holdAnyCannotRemoteOperator(); err != nil {
			return err
		}
	}
	return nil
}

// scopeContext contextual information to assist in the generation of pipeline.Pipeline.
type scopeContext struct {
	id       int32
	plan     *plan.Plan
	scope    *Scope
	root     *scopeContext
	parent   *scopeContext
	children []*scopeContext
	regs     map[*process.WaitRegister]int32
}

// Compile contains all the information needed for compilation.
type Compile struct {
	witness             *plan2.WitnessPlan // local physical choice, cleared after compileQuery
	witnessMemory       *process.ExecutionTransientMemoryReservation
	witnessProof        *engine.KeyRunProof
	closeWitnessReaders func()
	// Consumer decisions for this compilation only. The cached query retains
	// its null-aware facts even while physical operators are being built.
	nullAwarePlain map[*plan.Node]struct{}
	// nullAwareLimit: see NullAwareSessionLimit.
	nullAwareLimit nullAwareLimit
	// Unprepared source metadata owners, never scheduled or run.
	dependentSourceScopes []*Scope
	scopes                []*Scope
	// Shared broadcast HashBuild producers are attached after downstream placement.
	pendingProductBuilds []*pendingProductBuild
	// Non-owning producer regions: true marks an independent auxiliary job;
	// false marks its result owner for original-error arbitration.
	auxiliaryProductScopes map[*Scope]bool
	recursiveRetirement    *recursiveRetirementState
	// siriusRead is the single terminal owner for a hinted offload. It remains
	// nil for every native statement.
	siriusRead *siriusReadOwner

	pn                       *plan.Plan
	indexMaintenanceSpec     *executor.IndexMaintenanceSpec
	indexMaintenanceLiterals []string
	indexMaintenanceNodeID   int32
	// Semantic values for a prepared CTAS follow-up INSERT. SQL text transport
	// alone cannot recover the source type of each original parameter.
	preparedParamValues []any
	// Proof belongs to this bound execution and physical plan generation.
	preparedJoinDiagnosticFree bool
	// Validated for this execution only; never retained by a cached plan.
	executionIntent            *plan2.ExecutionIntent
	capturedExecutionTopology  bool
	preflightPending           bool
	txnOffsetPending           bool
	preserveProcessOnPoolClear bool

	execType plan2.ExecType

	// fill is a result writer runs a callback function.
	// fill will be called when result data is ready.
	fill                func(*batch.Batch, *perfcounter.CounterSet) error
	resultSink          ResultSink
	executionGeneration uint64
	// affectRows stores the number of rows affected while insert / update / delete
	affectRows   *atomic.Uint64
	createdTable *util.CreatedTable
	// cn address
	addr string
	// db current database name.
	db string
	// tenant is the account name.
	tenant string
	// uid the user who initiated the sql.
	uid string
	// sql sql text.
	sql       string
	originSQL string

	retryTimes int
	anal       *AnalyzeModule
	// e db engine instance.
	e engine.Engine

	// proc stores the execution context.
	proc *process.Process
	// planSnapshotTS is owned by the compiled plan generation, not by proc.
	// A prepared Compile may be reset onto a newer transaction process while
	// retaining the physical plan built at this timestamp.
	planSnapshotTS    timestamp.Timestamp
	hasPlanSnapshotTS bool
	// Fixed CREATE target/declared-parent pins survive only this statement retry.
	createNamePinsAdmitted bool
	// planGenerationReused is true only when this execution admitted an
	// existing session/prepared generation. A definition rebuild clears it;
	// data-only retries retain it with the same logical generation.
	planGenerationReused bool
	// stringShuffleHashAlgorithm is selected once per execution. Retries keep
	// it, while a prepared pipeline's next Reset selects again from the rollout
	// gate. This prevents equal keys from changing owners mid-query.
	stringShuffleHashAlgorithm       process.StringShuffleHashAlgorithm
	stringShuffleHashAlgorithmFrozen bool
	// resultMetadataFrozen is set once a streaming consumer has materialized or
	// sent the current result schema. A definition retry may continue only when
	// the rebuilt logical plan exposes identical result metadata.
	resultMetadataFrozen atomic.Bool
	// planGenerationRebuilt is sticky for this Compile. Once a retry rebuilds
	// its logical plan, any frontend-owned prepared plan or physical topology
	// from the previous generation must not be reused.
	planGenerationRebuilt bool
	// runSqlToken tracks the current statement in txn operator coordination.
	runSqlToken uint64
	// sequenceState is the frontend-visible sequence state captured at the
	// beginning of this statement. It is restored before a retry generation so
	// a failed attempt cannot publish stale CURRVAL/LASTVAL values.
	sequenceState sequenceStatementState
	// TxnOffset read starting offset position within the transaction during the execute current statement
	TxnOffset int

	MessageBoard *message.MessageBoard

	cnList                engine.Nodes
	queryPlacement        schedule.QueryDecision
	querySchedulingIntent schedule.SchedulingIntent
	schedulingTrace       *schedule.TraceRecorder
	schedulingAttempt     schedule.TraceAttemptID
	// ast
	stmt tree.Statement
	// foundRowsOwnerNode is the final result node allowed to publish the
	// SQL_CALC_FOUND_ROWS count. Nested LIMIT/OFFSET nodes are not owners.
	foundRowsOwnerNode *plan.Node
	// materializedSQLSelectLimitOwner is the exact final-result node on which
	// materializeSQLSelectLimit temporarily installed the session row cap.
	// Keeping its identity avoids inferring top-level ownership from arbitrary
	// LIMIT/OFFSET nodes introduced by nested queries or optimizer rewrites.
	materializedSQLSelectLimitOwner *plan.Node

	counterSet *perfcounter.CounterSet

	nodeRegs map[[2]int32]*process.WaitRegister
	stepRegs map[int32][][2]int32

	materializedSinkScanNodes map[int32][]int32
	sequencePublications      map[int32]bool
	joinRequirements          *joinRequirements
	replaceSource             *materialized.Source
	replaceInput              *replaceInput
	materializedSources       map[int32]*materialized.Source
	// productL2IgnoredOf holds, by product_l2 join node, how it treats the rows its IVF-FLAT index
	// cannot store.
	productL2IgnoredOf    map[*plan.Node]*productl2.Ignored
	materializedReaderIDs map[[2]int32]int
	// serialSinkScans caches materializedScanIsSerial for the compiled query.
	serialSinkScans   map[int32]bool
	serialSinkScansOf *plan.Query

	// cnLabel is the CN labels which is received from proxy when build connection.
	cnLabel map[string]string

	buildPlanFunc         func(ctx context.Context) (*plan2.Plan, error)
	buildFallbackPlanFunc func(ctx context.Context) (*plan2.Plan, error)
	startAt               time.Time
	// use for duplicate check
	fuzzys []*fuzzyCheck

	lockMeta   *LockMeta
	lockTables map[uint64]*plan.LockTarget
	// prePipelineLockTableID requests normal table-lock admission for one newly
	// created target of an internal INSERT. It is not a proof of a held lock.
	prePipelineLockTableID uint64
	// loadUniqueIndexPromotion is coordinator-local execution state shared only
	// with physical retry compiles. It is never serialized into a remote scope or
	// written back into the canonical logical plan.
	loadUniqueIndexPromotion      *loadUniqueIndexPromotionState
	loadUniqueIndexPromotionOwner bool
	loadPromotionRangeRetry       *loadPromotionCSVRange

	// Lazy scopes may register folds while another scope evaluates block filters.
	// Protect both the registry and its mutable executors for the whole operation.
	filterExprMu   sync.Mutex
	filterExprExes []colexec.ExpressionExecutor
	// recursivePaginationShare is execution-local memo state for a recursive
	// CTE's volatile OFFSET and its non-feedback result consumer.
	recursivePaginationShare *colexec.PaginationExpressionShare

	// compiledLocalRuntimeFilterNodes records SINGLE nodes with current-CN
	// runtime-filter producers which were actually visited by compilePlanScope.
	// It is statement-local and excludes physically pruned subtrees.
	compiledLocalRuntimeFilterNodes []int32
	// Non-owning, compileQuery-generation evidence for complete broadcast
	// publishers of optional runtime filters and join domains.
	completeBroadcastBuilds map[vm.Operator]bool
	localRuntimeDomains     []*runtimefilter.LocalDomain

	needLockMeta bool
	needBlock    bool
	isPrepare    bool
	// Immutable PREPARE-time floor, inherited by every physical generation.
	groupConcatMaxLenFloor uint64
	disableRetry           bool
	isInternal             bool
	// temporaryDDLInExecutorTxn keeps temporary CREATE/DROP in the transaction
	// owned by the SQL executor. It is intentionally separate from isInternal,
	// which also controls routing and other execution policy.
	temporaryDDLInExecutorTxn bool
	// Shared by retry generations so a direct-client temporary DROP reached in
	// an earlier attempt is published if retry setup later fails terminally.
	temporaryDropRetryStage *temporaryDropRetireStage
	// Run owns publication after every possible retry decision, including
	// errors that occur after the DROP scope itself has returned successfully.
	temporaryDropRetryActive bool
	// resourceAttemptOwnerEligible is set only for the top-level statement
	// Compile. The statement root still arbitrates the single actual owner.
	resourceAttemptOwnerEligible bool
	// lockingReadPlan belongs to the compiled plan and survives prepared Reset.
	lockingReadPlan              bool
	allocationAccountRegistry    *mpool.AllocationAccountRegistry
	allocationAccountLimit       uint64
	allocationControllerProvider func() (mpool.AllocationCapacityController, error)
	allocationTerminalExporter   func(mpool.AllocationAccountTerminalSnapshot)
	allocationAccountOwners      []executionAllocationAccountOwner
	allocationAttempt            *statementAllocationAttempt
	remoteFragmentCounts         map[string]uint32
	remoteExecutionID            uuid.UUID
	hasMergeOp                   bool

	// ncpu set as system.GoRoutines() while NewCompile, instead of global static value.
	ncpu int
	// queryNCPU is an execution-local budget. ncpu remains the immutable
	// physical CN capacity used for placement and identity metadata.
	queryNCPU           int32
	adaptiveMarker      *moruntime.QueryConcurrencyMarker
	dopReleased         atomic.Bool
	adaptiveWrappedCtx  context.Context
	adaptivePreviousTop context.Context

	adjustTableExtraFunc     func(*api.SchemaExtra) error
	disableDropAutoIncrement bool
	skipDataBranchReclaim    bool
	keepAutoIncrement        uint64
	replacementTable         defines.TableIdentity
	// lastInsertIDBaseline is the session-visible LAST_INSERT_ID when this
	// statement started; a retry restores it.
	lastInsertIDBaseline      uint64
	ignorePublish             bool
	ignoreCheckExperimental   bool
	skipIndexTaskRegistration bool
	disableLock               bool

	icebergScanPlanner icebergapi.ScanPlanner
	icebergScanPlans   map[int32]*icebergapi.IcebergScanPlan
}

type RemoteReceivRegInfo struct {
	Idx      int
	Uuid     uuid.UUID
	FromAddr string
}

type fuzzyCheck struct {
	db        string
	tbl       string
	attr      string
	condition string

	// handle with primary key(a, b, ...) or unique key (a, b, ...)
	isCompound bool

	// exactFloatKey means the pipeline carries serial(FLOAT/DOUBLE) rather than
	// the scalar key. This preserves signed zero and NaN payload identity.
	exactFloatKey bool

	// handle with cases like create a unique index for existed table, or alter add unique key
	// and the type of unique key is compound
	onlyInsertHidden bool

	col          *plan.ColDef
	compoundCols []*plan.ColDef

	cnt int
}

type MultiTableIndex struct {
	IndexAlgo string
	// Compile DDL/ALTER paths keep physical index defs grouped by table type.
	// They should not infer logical INCLUDE metadata from one physical def.
	IndexDefs map[string]*plan.IndexDef
}

// ----------------------------------------------------------------------------------------------------------------

type ScopeAnalyzer struct {
	start        time.Time // Records the start time when the analyzer begins
	isStarted    bool      // Indicates whether the analyzer has started
	isStoped     bool      // Indicates whether the analyzer has stopped
	TimeConsumed int64     // Stores the total time consumed between Start and Stop in nanoseconds
}

// Start begins the time tracking. It will not start if it has already started or if it has been stopped.
func (sa *ScopeAnalyzer) Start() {
	if sa.isStarted {
		return
	}
	// Set the start time to the current time and mark the analyzer as started
	sa.start = time.Now()
	sa.isStarted = true
}

// Stop halts the time tracking and calculates the duration.
// It won't perform any actions if it has not started or if it has already been stopped.
func (sa *ScopeAnalyzer) Stop() {
	if sa.isStoped || !sa.isStarted {
		return
	}
	// Calculate the time duration since start and store it in TimeConsumed
	duration := time.Since(sa.start)
	sa.TimeConsumed = duration.Nanoseconds()
	sa.isStoped = true
}

// Reset clears the analyzer's state, allowing it to start again.
// Both isStarted and isStoped flags are reset.
func (sa *ScopeAnalyzer) Reset() {
	sa.TimeConsumed = 0
	sa.isStoped = false
	sa.isStarted = false
}

func NewScopeAnalyzer() *ScopeAnalyzer {
	return &ScopeAnalyzer{}
}
