// Copyright 2021 - 2022 Matrix Origin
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

package plan

import (
	"context"
	"encoding/base64"
	"fmt"
	"math"
	"strings"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	pb "github.com/matrixorigin/matrixone/pkg/pb/statsinfo"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
)

const (
	JoinSideNone       int8 = 0
	JoinSideLeft            = 1 << 1
	JoinSideRight           = 1 << 2
	JoinSideBoth            = JoinSideLeft | JoinSideRight
	JoinSideMark            = 1 << 3
	JoinSideCorrelated      = 1 << 4
	JoinSideOuter           = 1 << 5
)

type ExpandAliasMode int8

const (
	NoAlias ExpandAliasMode = iota
	AliasBeforeColumn
	AliasAfterColumn
)

type TableDefType = plan.TableDef_DefType
type TableDef = plan.TableDef
type ColDef = plan.ColDef
type ObjectRef = plan.ObjectRef
type ColRef = plan.ColRef
type Stats = plan.Stats
type Const = plan.Literal
type MaxValue = plan.MaxValue
type Expr = plan.Expr
type Node = plan.Node
type RowsetData = plan.RowsetData
type Query = plan.Query
type Plan = plan.Plan
type Type = plan.Type
type Plan_Query = plan.Plan_Query
type Property = plan.Property
type TableDef_DefType_Properties = plan.TableDef_DefType_Properties
type PropertiesDef = plan.PropertiesDef
type ViewDef = plan.ViewDef
type ClusterByDef = plan.ClusterByDef
type OrderBySpec = plan.OrderBySpec
type FkColName = plan.FkColName
type ForeignKeyDef = plan.ForeignKeyDef
type ClusterTable = plan.ClusterTable
type PrimaryKeyDef = plan.PrimaryKeyDef
type IndexDef = plan.IndexDef
type SubscriptionMeta = plan.SubscriptionMeta
type Snapshot = plan.Snapshot
type SnapshotTenant = plan.SnapshotTenant
type ExternAttr = plan.ExternAttr
type DataStreamScan = plan.DataStreamScan
type ForeignScan = plan.ForeignScan
type KafkaScan = plan.KafkaScan

const viewDependencyKeyPrefix = "\x00mo_view_dependency\x00"

// FormatViewDependencyKey preserves database and view identifiers separately,
// plus the complete optional table-level snapshot used to resolve the view.
func FormatViewDependencyKey(databaseName, viewName string, snapshot *Snapshot) (string, error) {
	var snapshotData []byte
	if IsSnapshotValid(snapshot) {
		var err error
		snapshotData, err = snapshot.Marshal()
		if err != nil {
			return "", err
		}
	}
	return viewDependencyKeyPrefix +
		base64.RawURLEncoding.EncodeToString([]byte(databaseName)) + "." +
		base64.RawURLEncoding.EncodeToString([]byte(viewName)) + "." +
		base64.RawURLEncoding.EncodeToString(snapshotData), nil
}

// ParseViewDependencyKey returns the database, view, and optional table-level
// snapshot recorded while binding a view. Plain database#view keys remain
// readable for callers that have not recorded the structured dependency form.
func ParseViewDependencyKey(viewKey string) (string, string, *Snapshot, error) {
	if !strings.HasPrefix(viewKey, viewDependencyKeyPrefix) {
		databaseName, viewName, ok := strings.Cut(viewKey, "#")
		if !ok || databaseName == "" || viewName == "" {
			return "", "", nil, moerr.NewInternalErrorNoCtx("invalid view dependency")
		}
		return databaseName, viewName, nil, nil
	}
	parts := strings.Split(viewKey[len(viewDependencyKeyPrefix):], ".")
	if len(parts) != 3 || parts[0] == "" || parts[1] == "" {
		return "", "", nil, moerr.NewInternalErrorNoCtx("invalid encoded view dependency")
	}
	databaseName, err := base64.RawURLEncoding.DecodeString(parts[0])
	if err != nil {
		return "", "", nil, err
	}
	viewName, err := base64.RawURLEncoding.DecodeString(parts[1])
	if err != nil {
		return "", "", nil, err
	}
	if parts[2] == "" {
		return string(databaseName), string(viewName), nil, nil
	}
	data, err := base64.RawURLEncoding.DecodeString(parts[2])
	if err != nil {
		return "", "", nil, err
	}
	snapshot := &Snapshot{}
	if err = snapshot.Unmarshal(data); err != nil {
		return "", "", nil, err
	}
	return string(databaseName), string(viewName), snapshot, nil
}

// ValidateSnapshotScope verifies that a relation belongs to the object covered
// by a named snapshot. Timestamp-only snapshots have no object restriction.
func ValidateSnapshotScope(
	snapshot *Snapshot,
	databaseName string,
	tableName string,
	databaseID uint64,
	tableID uint64,
) error {
	if snapshot == nil || snapshot.ExtraInfo == nil {
		return nil
	}

	switch snapshot.ExtraInfo.Level {
	case tree.SNAPSHOTLEVELCLUSTER.String(), tree.SNAPSHOTLEVELACCOUNT.String():
		return nil
	case tree.SNAPSHOTLEVELDATABASE.String():
		if snapshot.ExtraInfo.ObjId != databaseID {
			return moerr.NewInternalErrorNoCtxf(
				"database-level snapshot(%s) does not belong to the database(%s)",
				snapshot.ExtraInfo.Name,
				databaseName,
			)
		}
	case tree.SNAPSHOTLEVELTABLE.String():
		if snapshot.ExtraInfo.ObjId != tableID {
			return moerr.NewInternalErrorNoCtxf(
				"table-level snapshot(%s) does not belong to the table(%s-%s)",
				snapshot.ExtraInfo.Name,
				databaseName,
				tableName,
			)
		}
	default:
		return moerr.NewInternalErrorNoCtxf("unsupported snapshot level %q", snapshot.ExtraInfo.Level)
	}

	return nil
}

// SnapshotTableID returns the stable identity used by table snapshots. A
// copy-table ALTER replaces the physical table while preserving LogicalId.
func SnapshotTableID(tableDef *TableDef) uint64 {
	if tableDef == nil {
		return 0
	}
	if tableDef.LogicalId != 0 {
		return tableDef.LogicalId
	}
	return tableDef.TblId
}

// ValidateSnapshotDatabaseScope verifies that an operation scoped to a
// database is compatible with a named snapshot. A table snapshot cannot read
// database-wide metadata because it represents a single relation.
func ValidateSnapshotDatabaseScope(
	snapshot *Snapshot,
	databaseName string,
	databaseID uint64,
) error {
	if snapshot == nil || snapshot.ExtraInfo == nil {
		return nil
	}

	switch snapshot.ExtraInfo.Level {
	case tree.SNAPSHOTLEVELCLUSTER.String(), tree.SNAPSHOTLEVELACCOUNT.String():
		return nil
	case tree.SNAPSHOTLEVELDATABASE.String():
		if snapshot.ExtraInfo.ObjId != databaseID {
			return moerr.NewInternalErrorNoCtxf(
				"database-level snapshot(%s) does not belong to the database(%s)",
				snapshot.ExtraInfo.Name,
				databaseName,
			)
		}
	case tree.SNAPSHOTLEVELTABLE.String():
		return moerr.NewInternalErrorNoCtxf(
			"table-level snapshot(%s) cannot read database-wide metadata for database(%s)",
			snapshot.ExtraInfo.Name,
			databaseName,
		)
	default:
		return moerr.NewInternalErrorNoCtxf("unsupported snapshot level %q", snapshot.ExtraInfo.Level)
	}

	return nil
}

type CompilerContext interface {
	// Default database/schema in context
	DefaultDatabase() string
	// check if database exist
	DatabaseExists(name string, snapshot *Snapshot) bool
	// get table definition by database/schema
	Resolve(schemaName string, tableName string, snapshot *Snapshot, resolution *TableResolution) (*ObjectRef, *TableDef, error)
	// ResolveWithoutTemporaryAlias skips session aliases for standalone RENAME TABLE.
	// It retains catalog visibility, temporary ownership and access checks.
	ResolveWithoutTemporaryAlias(schemaName string, tableName string, snapshot *Snapshot, resolution *TableResolution) (*ObjectRef, *TableDef, error)
	// get index table definition by an ObjectRef, will skip unnecessary subscription check
	ResolveIndexTableByRef(ref *ObjectRef, tblName string, snapshot *Snapshot, resolution *TableResolution) (*ObjectRef, *TableDef, error)
	// Revalidate borrowed ordinary results after synchronous planning/reentry.
	BorrowedTableStillCurrent(*process.Process, *BorrowedTable) bool
	// get table definition by table id
	ResolveById(tableId uint64, snapshot *Snapshot) (*ObjectRef, *TableDef, error)
	// get the value of variable
	ResolveVariable(varName string, isSystemVar, isGlobalVar bool) (interface{}, error)
	// get the list of the account id
	ResolveAccountIds(accountNames []string) ([]uint32, error)
	// get the relevant information of udf
	ResolveUdf(name string, args []*Expr) (*function.Udf, error)
	// get needed info for stats by table, NOTE: Stats May indirectly access the file service
	Stats(obj *ObjectRef, snapshot *Snapshot) (*pb.StatsInfo, error)
	// get origin sql string of the root
	GetRootSql() string
	// get username of current session
	GetUserName() string
	GetAccountId() (uint32, error)
	GetAccountName() string
	// GetContext get raw context.Context
	GetContext() context.Context

	// SetContext set raw context.Context
	SetContext(ctx context.Context)
	// GetDatabaseId Get database id
	GetDatabaseId(dbName string, snapshot *Snapshot) (uint64, error)

	GetProcess() *process.Process

	GetQueryResultMeta(uuid string) ([]*ColDef, string, error)
	SetBuildingAlterView(yesOrNo bool, dbName, viewName string)
	// is building the alter view or not
	// return: yes or no, dbName, viewName
	GetBuildingAlterView() (bool, string, string)
	GetStatsCache() *StatsCache
	GetSubscriptionMeta(dbName string, snapshot *Snapshot) (*SubscriptionMeta, error)
	CheckSubscriptionValid(subName, accName string, pubName string) error
	SetQueryingSubscription(meta *SubscriptionMeta)
	GetQueryingSubscription() *SubscriptionMeta
	IsPublishing(dbName string) (bool, error)
	BuildTableDefByMoColumns(dbName, table string) (*TableDef, error)
	ResolveSubscriptionTableById(tableId uint64, pubmeta *SubscriptionMeta) (*ObjectRef, *TableDef, error)

	ResolveSnapshotWithSnapshotName(snapshotName string) (*Snapshot, error)
	CheckTimeStampValid(ts int64) (bool, error)

	//InitExecuteStmtParam replaces the plan of the EXECUTE by the plan generated by the PREPARE.
	//return
	//	the plan generated by the PREPARE
	//	the statement generated by the PREPARE
	InitExecuteStmtParam(execPlan *plan.Execute) (*plan.Plan, tree.Statement, error)

	GetSnapshot() *Snapshot
	SetSnapshot(snapshot *Snapshot)
	GetViews() []string
	SetViews(views []string)

	GetLowerCaseTableNames() int64
}

// SubscriptionMetadata carries both publication membership and the
// subscriber-local RBAC scope that was established before the planner crosses
// into the publisher catalog. AllTablesVisible and VisibleTableIDs are
// mutually exclusive representations of that subscriber-side scope.
type SubscriptionMetadata struct {
	Meta             *SubscriptionMeta
	AllTablesVisible bool
	VisibleTableIDs  []uint64
}

// SubscriptionMetadataProvider enumerates the active subscriptions whose
// metadata is visible to the current account and active role closure.
// maxCandidates is the remaining statement admission budget. Implementations
// must fail instead of returning a partial result when more active catalog
// candidates exist, and must bound catalog materialization to at most
// maxCandidates+1 rows before performing visibility expansion.
type SubscriptionMetadataProvider interface {
	GetSubscriptionMetadata(snapshot *Snapshot, maxCandidates int) ([]*SubscriptionMetadata, error)
}

// TableDefStatsCompilerContext is an optional extension for compiler contexts
// that can bind a statistics read to the table definition used by the plan.
// Implementations should reject schema-bound statistics from another table
// definition version. Keeping this separate from CompilerContext preserves
// compatibility with lightweight and external planner contexts.
type TableDefStatsCompilerContext interface {
	StatsWithTableDef(
		obj *ObjectRef,
		tableDef *TableDef,
		snapshot *Snapshot,
	) (*pb.StatsInfo, error)
}

// UserVariableTypeResolver is an optional extension implemented by session
// compiler contexts. User variables are stored as text on the frontend wire
// path, but their assignment type is part of the statement contract used by
// numeric binding. Keeping this optional avoids widening CompilerContext for
// callers that do not have session user variables (for example metadata
// builders and lightweight test contexts).
type UserVariableTypeResolver interface {
	ResolveVariableType(varName string, isSystemVar, isGlobalVar bool) (Type, error)
}

// UserVariableRegexpCastResolver provides assignment result-category history
// exclusively for binary CAST declaration compatibility, not execution types.
type UserVariableRegexpCastResolver interface {
	ResolveVariableRegexpStringResult(varName string) (bool, error)
}

// UserVariableStringDomainResolver exposes the assigned value's domain override
// at binding time. A variable expression captures that domain in its VarRef,
// independently of its static Type. It does not rewrite the session value or
// EXECUTE USING parameters.
type UserVariableStringDomainResolver interface {
	ResolveVariableStringDomain(varName string, isSystemVar, isGlobalVar bool) (types.RuntimeStringDomain, error)
}

type Optimizer interface {
	Optimize(stmt tree.Statement) (*Query, error)
	CurrentContext() CompilerContext
}

type Rule interface {
	Match(*Node) bool                      // rule match?
	Apply(*Node, *Query, *process.Process) // apply the rule
}

// BaseOptimizer is base optimizer, capable of handling only a few simple rules
type BaseOptimizer struct {
	skipLocalDomains bool
	qry              *Query
	rules            []Rule
	ctx              CompilerContext
}

const currentCTEScopeProtocol int64 = 1

type ViewData struct {
	Stmt                string
	Definition          string `json:"definition,omitempty"`
	CheckOption         string `json:"check_option,omitempty"`
	DefaultDatabase     string
	SQLMode             *string          `json:"sql_mode,omitempty"`
	SecurityType        string           `json:"security_type,omitempty"`
	LowerCaseTableNames *int64           `json:"lower_case_table_names,omitempty"`
	Dependencies        []ViewDependency `json:"dependencies,omitempty"`
	// Views without this marker retain the released POW error behavior.
	PowerNullOnNonFinite bool `json:"power_null_on_non_finite,omitempty"`
	RadixMagnitude       bool `json:"radix_magnitude,omitempty"`
	// RequiredProtocolVersion records the minimum protocol needed to bind the
	// persisted view expression on a local CN. It is a defense-in-depth marker;
	// cluster admission remains the authoritative old-CN re-entry fence.
	RequiredProtocolVersion *int64 `json:"required_protocol_version,omitempty"`
	// CTEScopeProtocol records the CTE lexical-resolution generation this
	// definition was authored under. It follows the same persisted-marker
	// contract as RequiredProtocolVersion: definitions persisted before the
	// corrected displaced-declaration visibility carry no field (the released
	// writers omitted it) and rebind under the released legacy masking, while
	// every fresh CREATE/ALTER/CREATE-OR-REPLACE writer stamps the current
	// generation below so authored and upgraded deployments keep their
	// results without any definition rewrite.
	CTEScopeProtocol *int64 `json:"cte_scope_protocol,omitempty"`
}

// updateTargetScope borrows the existing target-side binding while UPDATE FROM
// temporarily joins its separate read sources. It is local to one bindUpdate call.
type updateTargetScope struct {
	join    *tree.JoinTableExpr
	context *BindContext
}

type QueryBuilder struct {
	// guardedPaginationTags identifies row numbers used to guard computed
	// scalar results until their correlation keys have matched.
	guardedPaginationTags map[int32]bool
	// quantifiedSubqueries counts the IN, ANY and ALL subqueries bound for
	// this statement, each reference of a view or CTE again. NOT IN gets its
	// NULL-correct join only when it is the only one (markNullAwareAnti).
	quantifiedSubqueries int
	// graphBudget bounds GRAPH_TABLE planning work for the whole statement.
	// It is allocated by the first GRAPH_TABLE the statement binds.
	graphBudget *graphPlanBudget
	// A single unfiltered shortest-path search feeding a result aggregate.
	graphArrival *graphArrival
	// graphScans holds the table references a GRAPH_TABLE generated for its
	// base tables. A graph is declared over persistent tables, so such a
	// reference never binds to a session temporary table of the same name.
	graphScans map[*tree.TableName]struct{}
	// graphNames holds the binding names of the GRAPH_TABLE factors written
	// without an alias, assigned per FROM clause.
	graphNames        map[*tree.AliasedTableExpr]string
	queryPublication  *queryPublicationBinding
	dmlRewriteTargets map[*tree.TableName]*dmlTargetRewrite
	dmlRewriteFilters map[int32]struct{}
	// syntheticPageSelects marks the exact *tree.Select nodes the ordinary
	// pagination wrap generated as internal page stages: pointer identity of
	// the generated page owner, not any alias spelling or shared flag.
	syntheticPageClauses map[*tree.SelectClause]bool
	// syntheticPageVisibleArity records the authored visible arity per
	// registered ordered page; lazily initialized by the wrap.
	syntheticPageVisibleArity map[*tree.SelectClause]int
	// clauseCorrespondence maps the cloned SelectClause pointers produced by the
	// pagination wrap copy back to the authored counterparts. The view star
	// expansion capture keys its freeze by the clause being bound: for a
	// paginated view that clause is a clone, while the catalog formatter
	// walks the authored statement, so the capture records the authored key.
	clauseCorrespondence map[*tree.SelectClause]*tree.SelectClause
	// routedRootSelect records the first select this builder binds for the
	// plan - the authored statement the executor actually routed. The
	// pagination helpers treat the routed root as the one authored position
	// an assignment or export clause may ride through the composition,
	// while every nested body (CTE bodies, view sources, set members)
	// stays subject to the plain duplicate-owner validation.
	routedRootSelect *tree.Select

	// syntheticStarOrdinals carries, for the wrap's generated star refs
	// only, the sole derived binding's visible column by relation tag and
	// ordinal, so duplicate authored headings bind positionally while a
	// user-written reference to the same name keeps its typed ambiguity.
	syntheticStarOrdinals map[*tree.UnresolvedName]syntheticStarOrdinal

	// Only binary string selectors can require projected text masks.
	binarySelectors   bool
	updateTargetScope *updateTargetScope

	// DELETE owns these generated scan identities. Optimizer consumers must
	// revalidate the binding and table after join rewrites.
	deleteIndexScanTables    map[int32]deleteIndexScan
	equalityRowBounds        map[*plan.Expr]float64
	planningInput            *PlanningInput
	scanBorrows              []scanBorrow
	borrowResolutionDisabled bool
	originalIndexScan        originalIndexScan
	integerPrecision         *integerPrecisionBuilder
	// Tracks the direct scalar operand currently being bound by BIT_COUNT.
	bitCountScalarTarget  *tree.Subquery
	correlationRouteNodes map[int32]bool
	dependentRelations    map[int32]bool
	preparedBindingProof  *bool
	groupedExtremumHaving []int32
	// Deep existential regions are owned by a SQL block, never by a partially
	// constructed node. The registry stays nil on the ordinary flattening path.
	nextExistentialBlock    uint64
	pendingExistentials     map[uint64]*pendingExistential
	hadPendingExistentials  bool
	existentialGateProjects map[int32]struct{}
	scalarSampleProjects    map[int32]struct{} // keyed by projection binding tag
	discardedExistenceAggs  map[[2]int32]bool
	inSubquerySorts         []inSubquerySortCandidate
	// DML projects that must export physical columns for downstream consumers,
	// including lock keys across CHECK/FK barriers and conflict-action slots.
	materializedDMLProjects map[int32]struct{}

	qry     *plan.Query
	compCtx CompilerContext
	// Only buildValueScan owns this borrowed scope. Ordinary VALUES keep ctx nil;
	// the actual subquery binder initializes it once and the owner restores it.
	valuesSubqueryBinding valuesSubqueryBinding
	// queryingSubscriptionMetadata is scoped to binding one account-wide
	// subscription metadata branch. It complements CompilerContext's publisher
	// routing state with subscriber-local table visibility.
	queryingSubscriptionMetadata *SubscriptionMetadata
	// subscriptionStatisticsPublisherBranches is the statement-wide admission
	// count for publisher STATISTICS view expansions. It is reserved before an
	// occurrence binds either its local view or any publisher view, so an
	// over-budget statement cannot produce a partial metadata plan.
	subscriptionStatisticsPublisherBranches int
	// subscriptionStatisticsPublicationTableEntries and
	// subscriptionStatisticsPublicationTableLiteralBytes account for the
	// per-publication IN-list literals that are expanded inside each publisher
	// branch. Branch count alone does not bound a publication containing a large
	// explicit table list.
	subscriptionStatisticsPublicationTableEntries      int
	subscriptionStatisticsPublicationTableLiteralBytes int
	// subscriptionStatisticsMetadata caches the complete, bounded visible set
	// per requested snapshot for this QueryBuilder. Sibling STATISTICS
	// occurrences reuse it instead of repeating catalog and RBAC enumeration.
	subscriptionStatisticsMetadata map[string][]*SubscriptionMetadata
	// persistedViewTarget is set structurally by CREATE/ALTER/regeneration
	// while one persisted view definition is bound. It is statement-local so
	// detached CTE contexts cannot lose the private system-function owner.
	persistedViewTarget string

	ctxByNode []*BindContext
	// Synthetic scalar reaggregations preserve earlier scalar outputs as
	// grouping keys. Each alias keeps its original column identity through
	// final column pruning without changing the executable plan format.
	scalarReaggAliases             map[int32][]scalarReaggAlias
	rangeScalarDedupCandidates     []int32
	headingProvenanceByNode        map[int32]headingProvenanceMap
	validationPrivilegeCarriers    []*plan.Node
	validationPrivilegeCarrierKeys map[string]struct{}
	nameByColRef                   map[[2]int32]string
	// Logical SQL bindings for scan projections, keyed by the scan's binding tag.
	// Regular index scans keep their physical column names in nameByColRef.
	scanTableAliasByTag map[int32]string
	protectedScans      map[int32]int
	// vectorRowFetchScans holds the base-table scans that fetch the rows of vector index
	// candidates; a secondary index on such a scan may only replace it (index-only).
	vectorRowFetchScans map[int32]struct{}
	// Vector PRE producers survive the reset of the early project guards.
	vectorMembershipScans map[int32]struct{}
	// indexOnlyAccess restricts the regular-index rewrite in progress to index-only scans.
	indexOnlyAccess      bool
	updateTargetScans    map[int32]struct{}
	projectSpecialGuards map[int32]*specialIndexGuard
	// projectAnchoredSorts holds Top-K SORT node ids that a PROJECT directly above them
	// will anchor the vector rewrite on. applyIndices walks children first, so without
	// this the SORT-anchored entry point would claim the classic
	// PROJECT -> SORT -> SCAN shape before the project ever ran, losing the project's
	// column information and with it the index-only scan.
	projectAnchoredSorts   map[int32]struct{}
	setBitmapByDisplayNode map[[2]int32]int32
	usingMemberLists       memberLists
	indexHintsByScan       map[int32]*indexHintSet
	indexHintOwnerByNode   map[int32]int32
	// normalizedForcedJoins records INNER joins whose forced table was moved
	// from build to probe before physical distribution planning. The marker is
	// statement-local so applyIndicesForJoins can retain generic hint fallback
	// only for joins whose orientation this rewrite changed.
	normalizedForcedJoins       map[int32]struct{}
	preserveSinkProjection      map[int32]struct{}
	preserveLockProjection      map[int32]struct{}
	preserveFilterProjection    map[int32]struct{}
	preservePreInsertProjection map[int32]struct{}
	preserveInsertProjection    map[int32]struct{}
	preserveScanProjection      map[int32]struct{}
	positionalSinkScans         map[int32]struct{}
	logicalDeleteSteps          map[uint64][]replaceDeleteSource
	recursiveUpdateSteps        map[uint64][]recursiveUpdateSource
	deferredGeneratedFkGuards   []func(replaceTarget *replaceTargetInfo) error
	// fullTableUpdateLockTargets contains only the exclusive targets admitted for
	// an unrestricted, single-target UPDATE after complete-keyspace and lock-order
	// checks. Planner-local metadata lets the final cardinality pass choose table
	// locks without weakening bounded UPDATE predicates into table-wide locks.
	fullTableUpdateLockTargets map[*plan.LockTarget]struct{}
	// fullTableUpdateSourceTableID identifies the single logical target whose
	// complete scan cardinality can safely repair an underestimated LOCK_OP
	// cardinality. The accompanying flag keeps table ID zero representable in
	// planner tests and fail-closed mock catalogs.
	fullTableUpdateSourceTableID    uint64
	hasFullTableUpdateSourceTableID bool
	// userWindowNodes contains only WINDOW nodes produced from user
	// SELECT window expressions. Internal ROW_NUMBER windows used by correlated
	// LIMIT and DML deduplication must stay on their dedicated paths.
	userWindowNodes          map[int32]struct{}
	literalZeroValueWindows  map[*plan.Expr]struct{}
	internalTopNWindows      map[int32]struct{}
	partitionTopNWindowNodes map[int32]struct{}
	// distinctKeyLocalPreAggs marks the first (group keys, DISTINCT key)
	// Group in Path B. It must retain local ownership so duplicate rows are
	// removed before any exchange.
	distinctKeyLocalPreAggs map[*plan.Node]struct{}
	// distinctKeyShuffleCols marks the second pair Group and the DISTINCT-key
	// column that owns its exchange. Both maps are planner-local; HashMapStats
	// carries the final physical decision after shuffle planning.
	distinctKeyShuffleCols map[*plan.Node]int32
	// Candidate-specific input estimate after a group domain filter. Never an admission bound.
	filteredGroupBuildRows map[*plan.Node]float64

	// base-table joins built by the fulltext rewrite whose driving search an outer score
	// sort may bound like the implicit LIMIT, keyed by join node id.
	fulltextBoundableJoins map[int32]fulltextBoundableJoin

	// ftJoinServed records the MATCHes rewritten while applyIndices walked a JOIN's children,
	// paired with the fulltext node producing each score. applyIndices recurses children
	// first, so those scans already exist when the PROJECT above the join is visited -- but
	// that PROJECT is a different call frame and gets no return value from them. A MATCH in
	// its select list is resolved against this.
	//
	// Never reset, and it does not need to be: a QueryBuilder is built per statement, and
	// within one build every binding tag is unique, so an entry can only ever be matched by a
	// MATCH on the very table instance it came from -- steps and subqueries cannot collide.
	// If a builder is ever reused across statements, this must be cleared with it.
	ftJoinServed []fulltextServedMatch

	tag2Table  map[int32]*TableDef
	tag2NodeID map[int32]int32
	// sinkScanNdvVisiting holds the Sink Scans whose column NDV is being
	// followed into their producer (sinkScanColNdv).
	sinkScanNdvVisiting map[int32]bool
	// syntheticNDVCols is an explicit allowlist for planner-generated column
	// bindings whose Expr.Ndv was copied from a real source expression. Unknown
	// synthetic bindings must not make arbitrary carried estimates authoritative.
	syntheticNDVCols map[[2]int32]struct{}

	nextBindTag      int32
	nextMsgTag       int32
	nextSQLUdfCallID uint64
	// tableUdfPath lists the table functions being inlined, innermost last,
	// to refuse a function that reaches itself.
	tableUdfPath []string
	// tableUdfNodes are the output nodes of inlined SQL table functions.
	tableUdfNodes      map[int32]struct{}
	udfResolutionCount uint64
	// udaNames: whether a "db.name" is a user-defined aggregate.
	udaNames                    map[string]bool
	udfExpansionDepth           uint32
	zeroScalarRewriteGeneration uint64
	zeroScalarArgumentWrappers  []int32
	// Tracks discarded scalar sources even when their carrier was deduplicated.
	zeroScalarRetentionGeneration uint64
	// Tracks special checks in isolated validation builders nested in a scalar.
	zeroScalarValidationSpecialGeneration uint64
	zeroScalarPrograms                    map[uint32]struct{}
	zeroScalarPolicy                      zeroScalarPolicy
	zeroScalarRequiredLiveNodes           map[int32]zeroScalarLiveRequirement
	hasZeroScalarSourceCandidate          bool
	// Negative AuxIds identify memoized expression sources across every bind
	// context that can contribute expressions to this query.
	nextVolatileExprMemoID int32
	// nextRoutineCallID gives every typed routine expression a plan-local
	// callsite identity. It is deliberately separate from the SQL body
	// substitution counter: lowering must not make a callsite depend on the
	// number of generated parameter markers.
	nextRoutineCallID uint64

	isPrepareStatement     bool
	mysqlCompatible        bool
	mysqlFullGroupByCompat bool
	// boolSumAvgCompat is the ENABLE_BOOL_SUMAVG sql_mode, resolved once per
	// builder like the two flags above so every bind path (direct, HAVING,
	// window, PREPARE) reads the same decision.
	boolSumAvgCompat      bool
	noUnsignedSubtraction bool
	// matrixOneNativeMode is the statement's D11 MatrixOneNativeMode
	// decision, resolved once by the same single resolver the BindContext and
	// DDL expression carriers use. It is stored as the native-mode flag by
	// itself (false by zero value) so literal QueryBuilder constructions -
	// the stats re-planner - keep the MySQL-compatible default; GetContext
	// attaches the resulting boolean-contracts scalar so builder-scoped DML
	// assignment casts and projected rewrites bind with the statement's
	// actual mode instead of the absent-scalar default.
	matrixOneNativeMode   bool
	divPrecisionIncrement int32
	isForUpdate           bool // if it's a query plan for update
	isRestore             bool
	isRestoreByTs         bool
	skipStats             bool
	isInsertIgnore        bool // INSERT IGNORE: over-length CHAR/VARCHAR writes are truncated instead of rejected
	isUpdateIgnore        bool // UPDATE IGNORE: assignment conversions keep the statement's ignore policy
	// isBindingDMLWrite records that the statement this QueryBuilder owns is
	// an INSERT/REPLACE/UPDATE write. It is the statement-kind provenance for
	// shared expression binding, independent of any process profile, so a
	// PREPARE building the same write plan routes conversions identically.
	isBindingDMLWrite bool
	isODKU            bool // INSERT ... ON DUPLICATE KEY UPDATE: retain action provenance
	deleteSteps       map[deleteSourceKey]int32
	deleteFKActions   *deleteForeignKeyActions

	// Ordinary LOAD validates real primary keys while retaining the bulk-write plan.
	checkLoadPrimaryKey bool

	// Number of physical partitions sharing each multi-key REPLACE
	// validation scan's exact-key filter, including colocated indexes.
	replaceProbePartitions map[*plan.Node]int32

	// Only the snapshot PK/UNIQUE lookup joins generated for a single
	// VALUES row. Each lookup can match at most one stored identity.
	singleRowOnDupProbes       map[int32]bool
	insertHasOnDuplicateUpdate bool // statement-local: keep pure INSERT IGNORE auto-increment handling out of ODKU

	// spill memory for aggregate function
	// jsonProbeFtNodes marks the fulltext index-scan nodes built for a json
	// PROBE — a prefilter the optimizer injected, not a user MATCH. Their score
	// is a constant, so the passes that rank by relevance must skip them, and
	// they sit under a GROUP BY that does not re-expose the scan's columns.
	jsonProbeFtNodes map[int32]bool

	// jsonProbeTail records, per base-scan node id, that a mandatory json_extract probe against an
	// async index must SELF-COMPLETE: the fulltext2 search reader binds the generation it actually
	// searched at runtime and unions a table_changes tail up to the read snapshot, so no UNION arm is
	// built in the plan. The value is the reconstructed tail SQL, shown in EXPLAIN (Verbose) via the
	// node's Stats.Sql -- so the internally-run tail is visible, not a black box. Set by
	// addJSONFulltextProbes, consumed at the join splice (Stats.Sql) and by buildFulltext2SearchCfg
	// (which flips TableConfig.ProbeTail). Presence ⇒ self-complete; absent ⇒ MATCH / synchronous.
	jsonProbeTail map[int32]jsonProbeTailInfo

	aggSpillMem int64

	// spill memory for join
	joinSpillMem int64

	// spill memory for sort / merge order
	sortSpillMem int64

	optimizerHints *OptimizerHints
	// sqlCalcFoundRows disables limit pushdown that would otherwise stop a
	// source before the complete result count can be observed.
	sqlCalcFoundRows bool
	// sessionSelectLimitMayStopEarly records a finite ordinary
	// sql_select_limit or a dynamic prepared one. Such a top-level cap is
	// materialized only after optimization and therefore cannot appear in the
	// logical drain-witness walk.
	sessionSelectLimitMayStopEarly bool

	// optimizationHistory records key optimization steps for debugging remap errors
	// Only records when optimizations actually change the plan structure
	optimizationHistory []string

	// orderingJoins is set from the start of a step's optimization until its
	// joins are ordered and rotated. Estimates that are right on average but
	// compound an input's underestimate are left out then: see
	// fewKeysJoinRows.
	orderingJoins bool

	// capacityRows holds each node's output rows under the estimate join
	// ordering uses, recorded once its joins are ordered. A filter sized
	// before its input runs is sized for the larger of these and the final
	// estimate: too small a filter passes most of what it should reject.
	capacityRows map[*plan.Node]float64

	// runtimeFilterScans holds, for each join whose runtime filter scaled a
	// scan of its probe input, that scan and the rows it was scaled to. The
	// join's estimate then must not apply the build side's filtering again.
	runtimeFilterScans map[*plan.Node]runtimeFilterScan

	// groupingSetCandidates are internally generated UNION ALL branches whose
	// common input can be shared after CTE reuse has established any nested
	// producer boundaries.
	groupingSetCandidates []groupingSetCandidate
	// groupingFlags records each aggregate group tag's active GROUP BY keys,
	// for foldGroupingFunctions.
	groupingFlags map[int32][]bool
	// splitGroupingSetCoarseAggs marks the large coarser half of a direct
	// ROLLUP split. Keep its partial aggregation local: shuffling a key that
	// the coarser sets roll up creates a hot owner for those sets.
	splitGroupingSetCoarseAggs map[*plan.Node]struct{}
	// sharedMaterializationMemoryBytes and sharedMaterializationSpillBytes are
	// the conservative cumulative reservations made by planner-introduced CTE
	// and grouping-set sources. They prevent individually valid rewrites from
	// jointly exceeding explicit statement caps.
	sharedMaterializationMemoryBytes float64
	sharedMaterializationSpillBytes  float64
	// scalarAggregateKeyDomains holds the SEMI joins pushdownScalarAggregateKeys
	// added below a decorrelated aggregate. Each only drops groups that no
	// outer row reads.
	scalarAggregateKeyDomains map[int32]struct{}

	// Irregular index (IVF/fulltext) synchronous maintenance for the modern DML
	// path. The modern dedup+MULTI_UPDATE handles the base table and regular
	// indexes (1:1 row mapping); irregular indexes need computed 1:N maintenance
	// (tokenize / nearest-centroid) that cannot fit the UpdateCtx model. So the
	// new-row image is materialized into irregularMaintSourceStep, and the
	// maintenance sub-plans are appended after createQuery() (post-optimizer
	// form), mirroring how regular insert maintenance is built.
	//
	// For ON DUPLICATE KEY UPDATE the conflicting rows must also drop their old
	// index entries: irregularMaintDeleteStep holds the old-row image (keyed by
	// the immutable PK) from which delete sub-plans are built. It is -1 (unset)
	// for plain INSERT/LOAD where no old rows exist.
	irregularMaintSourceStep int32
	irregularMaintDeleteStep int32
	// irregularMaintDeletePkPos / Typ identify, inside the materialized maintenance
	// step, the base-table PK column the stale index entries are keyed by. For ODKU
	// this is the (immutable) final PK; for REPLACE it is the matched old row's PK,
	// which can differ from the new PK when the conflict is on a non-PK unique key.
	irregularMaintDeletePkPos int32
	irregularMaintDeletePkTyp plan.Type
	irregularMaintIndexes     []*plan.IndexDef
	// irregularMaintInsertOnlyIndexes are logical irregular indexes whose parts
	// cannot change in an ODKU conflict. Their insert maintenance reads only
	// non-conflicting rows from irregularMaintInsertOnlySourceStep; delete
	// maintenance is intentionally absent.
	irregularMaintInsertOnlySourceStep int32
	irregularMaintInsertOnlyIndexes    []*plan.IndexDef
	// irregularMaintValueChangedSourceSteps maps an affected logical index to a
	// derivative source containing only new rows or conflict rows whose stored
	// index inputs actually changed. Groups absent from the map retain the
	// conservative unfiltered maintenance source.
	irregularMaintValueChangedSourceSteps map[string]int32
	irregularMaintTableDef                *plan.TableDef
	irregularMaintObjRef                  *plan.ObjectRef
	irregularMaintSkipInsert              bool
	irregularUpdateMaints                 []irregularUpdateMaintenance
	// These exact filters are attached before late DML shuffle/placement passes.
	// Finalize their delivery after those passes have made the physical decision.
	irregularDeleteRuntimeFilters []irregularDeleteRuntimeFilter
	// queryCreated is set once createQuery has run. Irregular-index
	// maintenance planned before it is queued for finishIrregularIndexMaintenance.
	queryCreated bool

	// DML RETURNING consumes an attempt-local row image from a dedicated sink.
	// The mutation plan and the returning projection use independent SINK_SCAN
	// readers, so index/FK side-effect branches cannot multiply returned rows.
	returningSourceStep int32
	// returningFilterPos identifies an optional semantic eligibility selector in
	// the materialized row image. It filters only the RETURNING reader; mutation
	// readers continue to consume implicit FK action rows.
	returningFilterPos         int32
	returningRequested         bool
	bindingReturningProjection bool
	returningTableDef          *plan.TableDef
	returningTableName         string
	returningAlias             string
	returningColPos            map[string]int32
	// updateParentActionStack bounds recursive ON UPDATE actions by the active
	// physical-table path. Acyclic multi-layer cascades recurse normally; a
	// cycle is rejected before any mutation step is appended.
	updateParentActionStack map[uint64]int
	// updateAffectedRowsCols records selector columns added while self-referencing
	// FK action rows are folded into a root UPDATE stream. The physical writer
	// consumes every row, but SQL affected-row accounting includes only rows
	// selected by the original statement.
	updateAffectedRowsCols map[uint64]updateAffectedRowsColumn
	// insertInputKeysUnique is set while binding a plain INSERT ... SELECT when
	// the source primary key proves uniqueness of the target primary-key key.
	// It is consumed only by the target-PK DEDUP node; secondary unique-index
	// DEDUP nodes retain their existing duplicate-detection semantics.
	insertInputKeysUnique bool
	// sinkColRef records, per materialized step, the post-pruning column remap
	// produced by createQuery's final remapAllColRefs pass: {step, originalColPos}
	// -> newColPos. The irregular-index maintenance sub-plans are appended after
	// createQuery and read the (already column-pruned) materialized sink directly,
	// so positions recorded pre-prune (e.g. the REPLACE old-PK key) must be remapped
	// through this map before use.
	sinkColRef map[[2]int32]int

	// cteRefs contains only non-recursive CTEs that were actually bound. It is
	// populated lazily so unused CTE bodies retain their existing lazy-binding
	// semantics.
	cteRefs []*CTERef
	// viewRefs holds the CTERef recording each view's expansions, by
	// viewReuseKey; each is also in cteRefs.
	viewRefs map[string]*CTERef

	// Required CTE identity belongs to this builder, including validation-only builders.
	boundCTEs        map[*CTERef]map[*BindContext]*boundCTE
	semanticCTESinks map[int32]*boundCTE
	// Finalize after the complete statement binds, before optimizer rewrites.
	cteIdentityFinalized bool
	// Completed stable CTE roots, valid only until the next binding rewrite.
	stableCTERoots           map[int32]bool
	cteRecursiveBindingDepth int
	recursiveCTEOwners       map[int32]*CTERef

	// cteSinkNodes owns shared CTE publication schemas. Unlike other users of
	// CTESinkOption, all of their readers register for positional column remapping.
	cteSinkNodes map[int32]struct{}

	// localCTERoots identifies CTE boundaries before executable-column remapping.
	// Correlated producers must be parameterized before their consumers flatten.
	localCTERoots map[int32]bool
}

type irregularUpdateMaintenance struct {
	sourceStep              int32
	deleteStep              int32
	deletePkPos             int32
	deletePkTyp             plan.Type
	indexes                 []*plan.IndexDef
	insertOnlySourceStep    int32
	insertOnlyIndexes       []*plan.IndexDef
	valueChangedSourceSteps map[string]int32
	tableDef                *plan.TableDef
	objRef                  *plan.ObjectRef
	skipInsert              bool
}

type OptimizerHints struct {
	pushDownLimitToScan        int
	pushDownTopThroughLeftJoin int
	pushDownSemiAntiJoins      int
	aggPushDown                int
	aggPullUp                  int
	removeEffectLessLeftJoins  int
	removeRedundantJoinCond    int
	optimizeLikeExpr           int
	optimizeDateFormatExpr     int
	determineHashOnPK          int
	sendMessageFromTopToScan   int
	determineShuffle           int
	blockFilter                int
	applyIndices               int
	runtimeFilter              int
	joinOrdering               int
	forceOneCN                 int
	execType                   int
	disableRightJoin           int
	disableRightSingleRF       int
	sharedComputation          int
	subqueryPredicatePlanning  int
	printShuffle               int
	skipDedup                  int
	outerAntiPlanning          int
	// rollupSort: 1 forces the sort rollup path, 2 forces the legacy hash/
	// grouping-set path, and 0 selects using the ROLLUP cost model.
	rollupSort int
	// lateGroupFetch: non-zero keeps the wide group columns of a table in
	// GROUP BY instead of reading them after ORDER BY ... LIMIT.
	lateGroupFetch int
}

// cteOwnerNode keeps one immutable snapshot of the CTE whose body region a
// lookup runs inside. Nodes are appended at region entry and never rewritten
// in place, so nested CTE body regions compose their restrictions instead of
// overwriting each other.
type cteOwnerNode struct {
	cte  *CTERef
	next *cteOwnerNode
}

// pendingCTE reports whether cte is the later same-WITH declaration of any
// region owner on the chain: a name is withheld only when it belongs to that
// owner's pending declarations and the candidate entry
// carries the same WITH identity, so legal earlier siblings stay visible.
func (n *cteOwnerNode) pendingCTE(name string, cte *CTERef) bool {
	for node := n; node != nil; node = node.next {
		if node.cte == nil || cte == nil || cte.withClause == nil {
			continue
		}
		if node.cte.blockByName[name] == cte && cte.position > node.cte.position {
			return true
		}
	}
	return false
}

type CTERef struct {
	shadowedOuter *CTERef
	withClause    *tree.With
	// The declaration flag survives classification of a nonrecursive member.
	declaredRecursive bool
	isRecursive       bool
	ast               *tree.CTE
	blockByName       map[string]*CTERef
	position          int
	snapshot          *Snapshot
	declarationCtx    *BindContext
	occurrences       []cteOccurrence
	hasNestedRef      bool
	hasNestedUse      bool
}

type cteOccurrence struct {
	rootID            int32
	rootTag           int32
	ctx               *BindContext
	headings          []string
	headingProvenance headingProvenanceMap
	types             []plan.Type
	isCorrelated      bool
}

type CteBindState struct {
	cte                    *CTERef
	cteBindType            int
	recScanNodeId          int32
	recursiveRefQueryBlock *BindContext
}

func (state CteBindState) masked(name string) bool {
	if ref := state.cte; ref != nil {
		// Only later declarations from the active member's own WITH block
		// mask this name, even while binding a nested block.
		peer := ref.blockByName[name]
		return peer != nil && peer.position > ref.position
	}
	return false
}

const (
	// does not bind cte currently
	CteBindTypeNone = 0
	// bind initial select stmt of recursive cte currently
	CteBindTypeInitStmt = 1
	// bind recursive parts of recursive cte currently
	CteBindTypeRecurStmt = 2
	// bind non recursive cte currently
	CteBindTypeNonRecur = 3
)

type aliasItem struct {
	idx     int32
	astExpr tree.Expr
}

// aliasExpansion describes a wrapper that stands for a select item where the
// query names it. name is the written name, nil when the wrapper is not stored
// in the query's AST.
type aliasExpansion struct {
	projectPos int32
	name       *tree.UnresolvedName
}

// headingPart keeps the syntax provenance needed when a CTAS heading is
// normalized. Identifier text is lower-cased, while SQL string literals keep
// their spelling because format strings are case-sensitive. Keeping the
// segments separate avoids trying to infer syntax from apostrophes in the
// rendered heading (an apostrophe is valid identifier data too).
type headingPart struct {
	text    string
	literal bool
}

type headingProvenance struct {
	parts []headingPart
}

// headingProvenanceMap stores only output columns whose headings contain
// case-sensitive SQL string literals. Most planner outputs have no such
// metadata, so keeping this map nil avoids allocating one empty entry per
// heading (and avoids copying a full-width slice through every boundary).
type headingProvenanceMap map[int32]headingProvenance

func cloneHeadingProvenance(provenance headingProvenance) headingProvenance {
	if len(provenance.parts) == 0 {
		return headingProvenance{}
	}
	return headingProvenance{parts: append([]headingPart(nil), provenance.parts...)}
}

func headingProvenanceEqual(left, right headingProvenance) bool {
	if len(left.parts) != len(right.parts) {
		return false
	}
	for i := range left.parts {
		if left.parts[i] != right.parts[i] {
			return false
		}
	}
	return true
}

func cloneHeadingProvenances(provenances headingProvenanceMap) headingProvenanceMap {
	if len(provenances) == 0 {
		return nil
	}
	cloned := make(headingProvenanceMap, len(provenances))
	for i, provenance := range provenances {
		if len(provenance.parts) == 0 {
			continue
		}
		cloned[i] = cloneHeadingProvenance(provenance)
	}
	if len(cloned) == 0 {
		return nil
	}
	return cloned
}

func mergeHeadingProvenances(
	dst *headingProvenanceMap,
	src headingProvenanceMap,
	offset int32,
) {
	if len(src) == 0 {
		return
	}
	if *dst == nil {
		*dst = make(headingProvenanceMap, len(src))
	}
	for index, provenance := range src {
		if len(provenance.parts) == 0 {
			continue
		}
		(*dst)[offset+index] = cloneHeadingProvenance(provenance)
	}
}

func truncateHeadingProvenances(provenances *headingProvenanceMap, length int32) {
	if len(*provenances) == 0 {
		return
	}
	for index := range *provenances {
		if index >= length {
			delete(*provenances, index)
		}
	}
	if len(*provenances) == 0 {
		*provenances = nil
	}
}

type orderResolutionMetadata struct {
	bindAsts          []tree.Expr
	semanticKeysByTag map[int32][]string
}

type BindContext struct {
	// syntheticPageStar identifies the generated page while binding its
	// derived input and expanding its projection by ordinal.
	syntheticPageStar bool
	// ordinaryVisibleArity is the AUTHORED visible projection count of a
	// registered synthetic ordered page - the bare positional ORDER items
	// validate against it, never against the hidden carried columns the
	// composition appends under the star.
	ordinaryVisibleArity int
	// Deferred original-subject lookups used when a nested binder reaches
	// a synthetic page after its own local lookup, or when that page binds
	// a fully qualified direct ORDER expression.
	paginationCarryLookup map[paginationCarryName]paginationCarryBinding
	// DISTINCT carries refer to existing output positions, never added
	// projections. Only the synthetic page that asks for them consumes these.
	paginationProjectedCarry map[paginationCarryName]paginationCarryBinding
	bindingPageOrder         bool

	// SCRATCH glm80 (review #6031303617): MERGE clause-payload slot
	// registration OWNED BY THIS BIND CONTEXT (the merge select itself), and
	// a per-expression active flag set only around one expression's flatten.
	icebergMergeClauseSlots  map[int]bool
	icebergMergeClauseActive bool
	builder                  *QueryBuilder
	// Internal UPDATE/DELETE target projections need the persisted value for
	// old secondary-index keys. The user predicate in the same SELECT still
	// observes the session's virtual-column value.
	physicalGeneratedRefs    map[*tree.UnresolvedName]struct{}
	physicalMySQLSpecialRefs map[*tree.UnresolvedName]struct{}
	// Only the generated write projection can address policy-pruned columns.
	dmlPhysicalRefs map[*tree.UnresolvedName]struct{}

	// Owned by the synthetic SELECT of a joined UPDATE, never a subquery.
	joinedUpdate *joinedUpdateProjection

	// Tags whose rows can be NULL-extended by a join in this query block.
	nullExtendedTags map[int32]bool
	// The grouping/window rewrite owns this exact generated source. Neither
	// field is inherited by NewBindContext: genuine SQL boundaries stay real.
	integerPrecisionGeneratedSource     *tree.Select
	integerPrecisionTransparentBoundary bool
	integerPrecision                    *integerPrecisionBuilder
	// The current subquery directly forwards BIT_COUNT's scalar source.
	bitCountScalarForward   bool
	existentialBlock        uint64
	discardSQLUDFProjection bool
	subqueryNestingDepth    uint32

	binder Binder

	// outputColumnProvenance records planner-local source or pure-NULL identity
	// by output position. An explicit None prevents later transparent-boundary
	// code from rediscovering metadata after a semantic boundary has cleared it.
	outputColumnProvenance map[int32]OutputColumnProvenance
	// Locks are checked during binding. Only the publication's own context
	// carries this identity, independent of the later executable projection.
	queryPublicationOutput bool

	// mysqlSpecialOrderTypes records the storage type behind a visible ENUM/SET
	// display value.  It is planner-local semantic provenance: only a pure
	// display projection (or a pure column passthrough of one) may populate it.
	// A present key with a nil value explicitly suppresses provenance when a
	// multi-input construct proves the originating display contract unsafe.
	// The generated plan consumes the provenance by materializing an ordinary
	// numeric sort expression, so this metadata never crosses the plan wire.
	mysqlSpecialOrderTypes map[int32]*plan.Type
	// compoundOrderInputTag identifies the set output while binding its ORDER BY.
	// Reversible display values from this input can supply scalar numeric keys.
	compoundOrderInputTag int32
	// mysqlSpecialCanonicalTypes records outputs whose SQL-visible value has
	// already passed through GROUP BY or DISTINCT and must be canonically
	// re-encoded when a persisted View exposes an ENUM/SET catalog type.
	mysqlSpecialCanonicalTypes map[int32]*plan.Type
	// restoreViewMySQLSpecialTypes is inherited only while rebinding a persisted
	// View. It lets transparent derived/CTE query boundaries expose their raw
	// ENUM/SET values without changing ordinary query-boundary behavior.
	restoreViewMySQLSpecialTypes bool
	// mysqlSpecialRawProjectPositions maps a visible output position to a hidden
	// raw ENUM/SET sidecar in the query block's PROJECT. It is populated only
	// for row-preserving View ORDER BY boundaries.
	mysqlSpecialRawProjectPositions map[int32]int32
	// mysqlSpecialGroupStorageSlots maps a visible GROUP BY slot whose group
	// expression is an ENUM/SET display call to a hidden storage-identity group
	// slot appended beside it. Grouping on (display, storage) gives the group
	// key MySQL's ordinal/bitmask identity for declarations whose zero sentinel
	// and a valid member display identically as text (an empty label member),
	// and boolean-truth consumers above the GROUP BY read the hidden slot so
	// stored truth, never display text, decides the outcome. Planner-local only.
	mysqlSpecialGroupStorageSlots map[int32]int32

	// mysqlConditionalBooleanContracts resolves the statement's compatibility
	// scalar from the session flag (MatrixOneNativeMode) once per root context:
	// true binds IF/CASE conditions and every boolean context with the MySQL
	// storage-truth / in-domain JSON conditional semantics; false keeps the
	// exact pre-contract behavior (D11 two-carrier design, one scalar carried
	// on BindContext for the SELECT path and attached to contexts from
	// ddlExpressionContext for the standalone DDL binders). Children inherit
	// it; the hidden grouping sibling exists only when it is true.
	// mysqlConditionalBooleanContractsValid marks that a root context (or a
	// context with a resolved ancestor) resolved the session's decision - an
	// unsettled value never gates behavior, because the default session is
	// MySQL-compatible.
	mysqlConditionalBooleanContracts      bool
	mysqlConditionalBooleanContractsValid bool

	//cteByName saves all cte definitions in the current stmt
	cteByName map[string]*CTERef
	//cteState records state of binding cte
	cteState      CteBindState
	cteOwnerChain *cteOwnerNode
	// legacyCTEScope is set only on the isolated binding context of a
	// persisted view definition authored before the corrected displaced-
	// declaration visibility (a missing CTEScopeProtocol marker). Children
	// inherit it, and it restores the released masking behavior for that
	// binding alone: masked names fall through to the enclosing catalog and
	// displaced links are never consulted.
	legacyCTEScope bool
	// releasedTimeWindowPlacement marks a legacy-generation persisted relation whose
	// ordinary expansion keeps the released TimeWindow ownership: the incoming root
	// clause stays authoritative and peeled-wrapper TimeWindow clauses are neither
	// adopted nor duplicate-checked. It mirrors the same per-definition marker as
	// legacyCTEScope and inherits only through NewBindContext.
	releasedTimeWindowPlacement  bool
	sliding                      bool
	explicitSliding              bool
	isDistinct                   bool
	hasLimitOrOffset             bool
	hasHaving                    bool // query-block ownership survives constant HAVING elimination
	normalizeGroupingSetDistinct bool
	// groupingSetOrderHiddenCount marks the generated ORDER BY projections at
	// the tail of a grouping-set branch select list. They are qualified after
	// FROM binding with source-column-first ORDER BY semantics.
	groupingSetOrderHiddenCount int
	// groupingSetOrderAliases carries the original select-list expressions for
	// generated hidden ORDER BY projections. Unlike normal branch projections,
	// those expressions use source-column-first alias fallback semantics.
	groupingSetOrderAliases map[string][]tree.Expr
	// groupingSetOrderSourceProbes resolves names whose presence cannot be known
	// until the generated branch has bound its FROM scope.
	groupingSetOrderSourceProbes map[string]*tree.GroupingSetOrderSourceProbe
	// preserveOrderSemanticKeys retains source-scope projection identities for
	// a grouping-set branch whose UNION output otherwise loses that identity.
	preserveOrderSemanticKeys bool
	isCorrelated              bool
	hasSingleRow              bool
	isGroupingSet             bool
	groupingFuncAllowed       bool
	// A quantified comparison reduced to a scalar still must not aggregate
	// unmatched keys if doing so could introduce a data error.
	scalarizedQuantifier bool
	// sortRollup is set only for the single-query-block ROLLUP fast path. The
	// normal grouping-set rewrite remains available for all other forms.
	sortRollup bool

	//cteName denotes the alias of this BindContext.
	//it may be from view name, cte name or subquery name
	cteName string
	// cteDatabase is the exposed namespace of a view or rewritten table.
	// It belongs to this relation root; ordinary CTEs/subqueries leave it empty.
	cteDatabase string
	//cte in binding or bound already
	boundCtes map[string]*CTERef
	headings  []string
	// headingProvenance records only output positions with structural SQL
	// literal segments in an expression heading. CTAS uses it to preserve
	// case-sensitive format strings without confusing apostrophes that are part
	// of identifier text with string delimiters.
	headingProvenance headingProvenanceMap
	// generatedHeadingProvenance is keyed by output ordinal for the
	// ROLLUP/window rewrite. An ordinal avoids case-folding collisions between
	// headings such as DATE_FORMAT(..., '%M') and DATE_FORMAT(..., '%m').
	generatedHeadingProvenance headingProvenanceMap

	// captureViewStarExpansion is enabled only while binding a CREATE/ALTER
	// VIEW definition. Ordinary SELECT planning must not clone its select list
	// just to support view metadata persistence.
	captureViewStarExpansion bool
	// persistedExpressionProtocolRequirement is shared by the root view bind
	// context and all nested query blocks. It records protocol-sensitive
	// expressions immediately after function binding, before a bind-time fold
	// can erase the function from the persisted plan.
	persistedExpressionProtocolRequirement *int64
	ctasExecutionProtocolRequirement       *int64
	// expandedSelectLists records the expanded output for each SELECT clause
	// participating in a view definition, including UNION branches.
	expandedSelectLists map[*tree.SelectClause]tree.SelectExprs

	groupTag     int32
	aggregateTag int32
	projectTag   int32
	resultTag    int32
	sinkTag      int32
	windowTag    int32
	timeTag      int32
	sampleTag    int32

	groups     []*plan.Expr
	aggregates []*plan.Expr
	projects   []*plan.Expr
	results    []*plan.Expr
	windows    []*plan.Expr
	times      []*plan.Expr

	// pendingAggregateQuery is set after the pre-aggregate FROM/JOIN/WHERE/GROUP
	// BY clauses are bound and before HAVING, projection, and ORDER BY. At that
	// point SELECT/HAVING/ORDER BY aggregates may not have been appended to
	// aggregates yet, but the query block is already an implicit aggregate query
	// for ONLY_FULL_GROUP_BY correlation checks.
	pendingAggregateQuery bool

	// timeBoundaryType is the public type for _wstart/_wend. It is filled once
	// the time-window grouping key is bound, before the SELECT projection binds
	// boundary column references.
	timeBoundaryType *plan.Type

	groupByAst          map[string]int32
	groupByCanonicalAst map[string]int32
	// callValues holds the values of each N-value call whose f(x).k was
	// bound in this block, by the call's AST key: a whole f(x) later in the
	// block is then the row of its values without binding f(x) to learn them.
	callValues      map[string][]function.ReturnValue
	groupByParamAst map[string]int32
	// sampleGroupByAst retains the logical identity of stable GROUP BY
	// literals removed from the physical key. SAMPLE must still reject those
	// expressions even though ordinary projection binding should see literals.
	sampleGroupByAst map[string]struct{}
	aggregateByAst   map[string]int32
	// aliasExpandedExprs marks synthetic wrappers inserted when an ORDER BY or
	// HAVING alias is expanded and retains the selected projection position.
	// Binders can therefore resolve a cloned alias expression to its exact
	// projection instead of relying on an AST-wide aggregate cache.
	aliasExpandedExprs map[*tree.ParenExpr]aliasExpansion
	// groupConcatByExpr records the physical aggregate slot for each GROUP_CONCAT
	// AST node. HAVING is bound before SELECT, so an alias may materialize the
	// aggregate first; the later SELECT occurrence must reuse that exact slot.
	groupConcatByExpr      map[*tree.FuncExpr]int32
	sampleByAst            map[string]int32
	windowByAst            map[string]int32
	projectByExpr          map[string]int32
	timeByAst              map[string]int32
	whereFilters           []*plan.Expr
	flattenedVolatileExprs map[int32]*plan.Expr
	// Pagination is bound before SELECT expressions are flattened, but its
	// plan node is attached afterwards. Replay must not evaluate a skipped row.
	outerPaginationPending bool
	// gapFillWhereFilters preserves the complete bound WHERE tree before
	// subqueries are flattened into joins. Bounded GAPFILL inference must see
	// every timestamp predicate, including IN/ANY/ALL subquery operands.
	gapFillWhereFilters []*plan.Expr

	projectColByAst map[string]int32

	projectByAst          []SelectField
	groupedAnyValueHaving bool
	// graphOutputColumns keeps the natural name of a rewritten projection
	// by position after star expansion. An empty entry denotes an expression
	// that was anonymous before it was rewritten to a slot.
	graphOutputColumns map[int32]string
	// sampledProjectFields means the visible fields came from a grouping
	// branch whose SAMPLE executor can rearrange the physical slots.
	sampledProjectFields bool
	// projectSemanticKeys is populated only when preserveOrderSemanticKeys is
	// set, keeping the ordinary-query projection path allocation-free.
	projectSemanticKeys []string
	// orderResolution is allocated only for generated ROLLUP/CUBE window
	// boundaries that must preserve output AST categories and bound identity.
	orderResolution *orderResolutionMetadata

	numericProjectionTypes []Type
	// Only the SELECT writing the row owns its assignment targets. Numeric
	// inference may propagate into a subquery or set arm independently.
	assignmentTargets               []*Type
	numericTableProjectionTypes     map[*tree.Select][]Type
	numericTableProjectionAmbiguous map[*tree.Select][]bool
	numericCteByName                map[string]*CTERef

	timeAsts []tree.Expr

	aliasMap       map[string]*aliasItem
	aliasFrequency map[string]int

	bindings       []*Binding
	bindingByTag   map[int32]*Binding //rel_pos
	bindingByTable map[string]*Binding
	bindingByCol   map[string]*Binding
	// recursiveRef is the binding of the recursive CTE's reference to itself
	// when the FROM item of this context contains it. Its columns are not in
	// bindingByCol; see bindingOfColumn.
	recursiveRef *Binding
	// outerUsingCols maps an unqualified column name to the ordered list of
	// leaf tables whose values must be COALESCEd to produce the merged value.
	// Only populated when the column has been merged through at least one
	// FULL OUTER JOIN ... USING. Length is always >= 2 when present.
	outerUsingCols map[string][]string
	// sqlUdfArgs holds the already-bound arguments of the SQL UDF currently
	// being expanded in this query block. The UDF body uses body-unique marker
	// names for its $n parameters; resolving those markers from a child query
	// block turns the argument's column references into correlated references.
	sqlUdfArgs map[string]*plan.Expr
	// zeroScalarRootSourceSafe is set only after the original AST and the
	// complete binding pass prove the narrow LIMIT 0 source has no hidden
	// dependency or UDF expansion.
	zeroScalarRootSourceSafe bool

	// for join tables
	bindingTree *BindingTreeNode

	parent *BindContext
	// queryBlockOwner identifies the SELECT that owns this context. Structural
	// contexts created while binding one FROM clause inherit the owner, while a
	// nested SELECT replaces it when bindSelect starts.
	queryBlockOwner *BindContext
	// groupedBitCounts is keyed by the original group slot. A selector's
	// SELECT, HAVING and ORDER BY consumers share its representative.
	groupedBitCounts        map[int32]*Expr
	needsGroupedBitCountRow bool
	implicitGroupHaving     map[int32]*Expr

	// aggregateInputParent is set on a subquery context when that subquery is
	// bound as an aggregate argument of its parent query. Correlations back to
	// this parent are per-row aggregate inputs, not bare aggregate-query output
	// columns for ONLY_FULL_GROUP_BY validation.
	aggregateInputParent *BindContext

	defaultDatabase string

	// sample function related.
	sampleFunc SampleFuncCtx

	snapshot *Snapshot
	// all view keys(dbName#viewName)
	views []string
	//view in binding or already bound
	boundViews map[[2]string]*tree.CreateView
	// viewPath contains immutable per-view binding contexts, in authorization order.
	viewPath                  []*plan.ViewStep
	publishedViewSource       PublishedViewSource
	publishedViewSubscription *SubscriptionMeta
	// Default SHOW may already be binding in the publisher catalog.
	publishedViewInPublisherCatalog bool

	// lower is sys var lower_case_table_names
	lower int64

	groupingFlag []bool

	// Only GROUP BY validation consumes this query-block-local proof. It is
	// never a physical uniqueness property or prepared-execution state.
	fullGroupByInputNode  int32
	fullGroupByInputReady bool
	fullGroupByProof      *fullGroupByDependencyProof

	remapOption *tree.RewriteOption
}

// groupOutputType describes a group key after aggregation. A grouping-set
// branch emits a synthetic NULL for every inactive key, independent of the
// source expression's nullability.
func (bc *BindContext) groupOutputType(groupPos int32) Type {
	typ := bc.groups[groupPos].Typ
	if bc.sortRollup ||
		(groupPos >= 0 && int(groupPos) < len(bc.groupingFlag) && !bc.groupingFlag[groupPos]) {
		typ.NotNullable = false
	}
	return typ
}

func groupingFlagOutputType(typ Type, groupingFlag []bool, groupPos int32, sortRollup bool) Type {
	if sortRollup ||
		(groupPos >= 0 && int(groupPos) < len(groupingFlag) && !groupingFlag[groupPos]) {
		typ.NotNullable = false
	}
	return typ
}

type SelectField struct {
	ast tree.Expr
	// AsName is alias name for Expr
	aliasName string
	pos       int32
}

type NameTuple struct {
	table string
	col   string
	// coalesceArms is non-empty (len >= 2) only for FOJ-USING merged columns:
	// the ordered list of contributing leaf-table names so star-expansion at
	// this join node emits COALESCE(arm1.col, ..., armN.col) without consulting
	// the bind-context-wide outerUsingCols map (which is shared across sibling
	// subtrees and so cannot disambiguate two FOJ-USING(c) trees joined at the
	// same level).
	coalesceArms []string
}

type BindingTreeNode struct {
	using []NameTuple

	binding *Binding

	left  *BindingTreeNode
	right *BindingTreeNode

	// rightJoinUsingStar records the SQL surface order for an explicit
	// RIGHT JOIN ... USING or NATURAL RIGHT JOIN. The merged columns are
	// emitted before this node's children; the preserved right child then
	// precedes the left child for an unqualified star.
	rightJoinUsingStar bool
}

type Binder interface {
	BindExpr(tree.Expr, int32, bool) (*plan.Expr, error)
	BindColRef(*tree.UnresolvedName, int32, bool) (*plan.Expr, error)
	BindAggFunc(string, *tree.FuncExpr, int32, bool) (*plan.Expr, error)
	BindWinFunc(string, *tree.FuncExpr, int32, bool) (*plan.Expr, error)
	BindSubquery(*tree.Subquery, bool) (*plan.Expr, error)
	BindTimeWindowFunc(string, *tree.FuncExpr, int32, bool) (*plan.Expr, error)
	BindDefaultFunc(*tree.UnresolvedName, int32) (*plan.Expr, error)
	GetContext() context.Context
}

type baseBinder struct {
	sysCtx    context.Context
	builder   *QueryBuilder
	ctx       *BindContext
	impl      Binder
	boundCols []boundColumn
	// valueOf is the f(x).k being bound while its call f(x) binds; nil
	// otherwise. Only that call's UDF binding takes it.
	valueOf *valueSelection
	// Catalog FORMAT must choose its legacy string contract before binding
	// precision: some historical source types (e.g. DATE) cannot cast to INT64.
	persistedFormatCompatibility bool
	// Integer consumers own the source domain of their operands. An enclosing
	// default/assignment target must not pre-convert their numeric literals.
	integerArgumentSourceContext     bool
	preparedFieldArgumentContext     bool
	conditionalSQLUDFCall            bool
	numericParamType                 *Type
	numericSubqueryTarget            *Type
	numericFunctionTarget            bool
	allowCanonicalNameConstValueCast bool
	bindRawMySQLSpecialType          bool
	// suppressDefaultValueBindType prevents a destination column type from
	// changing the type of a nested literal while a function-specific binder
	// resolves that literal.  Some functions, such as INET_NTOA, have a
	// string-valued result but still preserve native numeric input overloads.
	suppressDefaultValueBindType bool
	// binaryLiteralUnderExplicitTextCast marks the source subtree of the
	// innermost user-written explicit CAST when that cast targets
	// non-binary-charset char/varchar/text. In that scope only hex/bit
	// literals skip the destination-column pre-coercion so the explicit
	// cast's own binary-to-text contract (invalid UTF-8 -> NULL + Warning
	// 1300) can apply. See numValDefaultBindType.
	binaryLiteralUnderExplicitTextCast bool
	// inetNtoaNumericLiteralContext preserves HEX/BIT literal provenance until
	// INET_NTOA can select its numeric overload.  Those literals are otherwise
	// materialized as binary strings by the generic literal binder.
	inetNtoaNumericLiteralContext bool
	subqueryInAggregateInput      bool
	aggregateInputCorrelation     bool
}

type boundColumn struct {
	name      string
	relation  int32
	columnPos int32
}

type DefaultBinder struct {
	baseBinder
	typ           Type
	cols          []string // Name-only SHOW scope; mutually exclusive with columns.
	columns       []*ColDef
	tableDef      *plan.TableDef
	allowSubquery bool
}

// ReplaceValueBinder binds the RHS value expressions of a `REPLACE ... SET`
// statement. MySQL evaluates an RHS reference to a target-table column as
// DEFAULT(col), so this binder resolves every column reference to that
// column's default expression instead of an actual row value.
//
// The typ field carries the destination column type so that literal values
// (especially DECIMAL / scientific-notation) bind with the same precision as
// DefaultBinder. BindExpr delegates to baseBindExpr which uses this typ to
// drive type-aware numeric binding.
type ReplaceValueBinder struct {
	baseBinder
	typ      plan.Type
	tableDef *plan.TableDef
}

type UpdateBinder struct {
	baseBinder
	cols []*ColDef
}

type OndupUpdateBinder struct {
	baseBinder
	scanTag             int32
	selectTag           int32
	tableDef            *plan.TableDef
	rowAlias            *insertRowAliasBinding
	targetDBName        string
	targetTableName     string
	lowerCaseTableNames int64
	// Whether the table has an ENUM or SET column, and which column of the
	// assignment is read as its label instead of its number, if any.
	hasEnumOrSet bool
	readsLabel   *tree.UnresolvedName
}

type TableBinder struct {
	baseBinder
	allowSubquery bool
	// joinOn marks the binder that resolves a JOIN ON predicate: there, an
	// unresolved table qualifier is out of clause scope, and the failure is
	// classified per MySQL as an unknown on-clause column instead of a
	// Postgres-style missing FROM entry.
	joinOn bool
}

type WhereBinder struct {
	baseBinder
	preparedSetSubqueries map[*tree.Subquery][]int32
}

type GroupBinder struct {
	baseBinder
	selectList          tree.SelectExprs
	projectionExprPos   int32
	allowScalarSubquery bool
}

type HavingBinder struct {
	baseBinder
	insideAgg             bool
	bindingProjectedAlias bool
	rollupHaving          bool
	bindingHaving         bool
}

type ProjectionBinder struct {
	baseBinder
	havingBinder      *HavingBinder
	numericTargetType *Type
	// allowGroupConcatReuse is scoped to ORDER BY binding. ORDER BY expressions
	// resolve against the aggregate result and must reuse an existing
	// GROUP_CONCAT slot when the same call is already selected. A grouped wrapper
	// remains independent because MySQL evaluates it as a per-group sort key.
	allowGroupConcatReuse bool
}

type OrderBinder struct {
	*ProjectionBinder
	selectList     tree.SelectExprs
	distinctBinder *distinctOrderBinder
}

type LimitBinder struct {
	baseBinder
	isOffset bool // true when binding OFFSET value, false when binding LIMIT count
}

type PartitionBinder struct {
	baseBinder
	// stored is set when the binder re-binds a table's stored partition
	// definition (ADD PARTITION, and a CREATE that replays a table: LIKE,
	// CLONE, TRUNCATE, a copying ALTER), which may call a user-defined
	// function created before new definitions refused them.
	stored bool
}

// SetBinder for 'set @var = expr'
type SetBinder struct {
	baseBinder
}

var _ Binder = (*TableBinder)(nil)
var _ Binder = (*WhereBinder)(nil)
var _ Binder = (*GroupBinder)(nil)
var _ Binder = (*HavingBinder)(nil)
var _ Binder = (*ProjectionBinder)(nil)
var _ Binder = (*LimitBinder)(nil)
var _ Binder = (*UpdateBinder)(nil)
var _ Binder = (*OndupUpdateBinder)(nil)
var _ Binder = (*ReplaceValueBinder)(nil)

var Sequence_cols_name = []string{"last_seq_num", "min_value", "max_value", "start_value", "increment_value", "cycle", "is_called"}

const (
	NotFound      int32 = math.MaxInt32
	AmbiguousName int32 = math.MinInt32
)

// syntheticStarOrdinal binds one generated page star reference to its
// sole derived binding's visible column by ordinal: the authored display
// name still travels on the heading, the type and tag stay owned by the
// binding itself.
type syntheticStarOrdinal struct {
	binding *Binding
	colPos  int32
}

type Binding struct {
	tag    int32
	nodeId int32
	// A sequential UPDATE binds RHS expressions against a projection of the
	// current row. Its generated columns still use the base table expression.
	virtualTimestampTable  *plan.TableDef
	virtualTimestampClass  []uint8
	virtualTimestampStaged bool
	db                     string
	table                  string
	tableID                uint64
	caseInsensitiveTable   bool // unaliased relation in a case-insensitive system schema
	// lower case: used for binding/lookup
	cols []string
	// original case: only for SELECT * display, must be same length as cols (or empty)
	originCols []string
	// Optional logical order of star expansion over the binding's physical columns.
	starColumnOrder []int32
	// headingProvenance carries expression-heading syntax through a derived
	// table/CTE so SELECT * can retain the original literal spelling. It is
	// sparse and keyed by column ordinal.
	headingProvenance headingProvenanceMap
	colIsHidden       []bool
	types             []*plan.Type
	// mysqlSpecialOrderTypes is aligned with cols. A non-nil entry means that
	// the string column is a pure display of the recorded ENUM/SET storage
	// type, and may therefore use definition-order semantics when ordered.
	mysqlSpecialOrderTypes []*plan.Type
	// mysqlSpecialCanonicalTypes is aligned with cols and propagates the
	// post-semantic canonical-value contract through transparent bindings.
	mysqlSpecialCanonicalTypes []*plan.Type
	// outputColumnProvenance is aligned with cols and carries planner-local
	// source or pure-NULL output identity. It is never serialized into the plan.
	outputColumnProvenance []OutputColumnProvenance
	// lower case
	colIdByName    map[string]int32
	isClusterTable bool
	defaults       []string

	dmlStorageColumns map[string]int32
}

const (
	maxLengthOfTableComment  int = 2048
	maxLengthOfColumnComment int = 1024
)

// fuzzy filter need to get partial unique key attrs name and its origin table name
// for Decimal type, we need colDef to get the scale
type OriginTableMessageForFuzzy struct {
	ParentTableName  string
	ParentUniqueCols []*ColDef
}

type MultiTableIndex struct {
	IndexAlgo       string
	IndexAlgoParams string
	IndexDefs       map[string]*plan.IndexDef
}

type RemapInfo struct {
	step           int32
	node           *plan.Node
	tip            string
	colRefCnt      map[[2]int32]int
	colRefBool     map[[2]int32]bool
	sinkColRef     map[[2]int32]int
	remapping      *ColRefRemapping
	interRemapping *ColRefRemapping
	srcExprIdx     int
}

func (info *RemapInfo) String() string {
	if info == nil {
		return "empty RemapInfo"
	}

	sb := strings.Builder{}
	sb.WriteString("colRefCnt:")
	for k, v := range info.colRefCnt {
		sb.WriteString(fmt.Sprintf("[%v : %v]", k, v))
	}
	sb.WriteString("colRefBool:")
	for k, v := range info.colRefBool {
		sb.WriteString(fmt.Sprintf("[%v : %v]", k, v))
	}
	sb.WriteString("sinkColRef:")
	for k, v := range info.sinkColRef {
		sb.WriteString(fmt.Sprintf("[%v : %v]", k, v))
	}
	sb.WriteString(info.remapping.String())
	sb.WriteString(info.interRemapping.String())

	return fmt.Sprintf(
		"step %d nodeId %d nodeType %s tip %s "+
			"%s "+
			"srcExprIdx %d ",
		info.step,
		info.node.NodeId,
		info.node.NodeType,
		info.tip,
		sb.String(),
		info.srcExprIdx,
	)
}
