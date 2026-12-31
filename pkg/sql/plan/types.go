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
	"strconv"
	"strings"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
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

const ViewSnapshotKeySuffix = "@ts="
const viewDependencyKeyPrefix = "\x00mo_view_dependency\x00"
const viewPrivilegeKeyPrefix = "\x00mo_view_privilege\x00"

// IsStructuredViewDependencyKey distinguishes encoded keys from legacy names.
func IsStructuredViewDependencyKey(key string) bool {
	return strings.HasPrefix(key, viewDependencyKeyPrefix)
}

// FormatViewPrivilegeKey records the logical account in which a view was
// resolved. This is separate from dependency keys used by DDL and restore.
func FormatViewPrivilegeKey(databaseName, viewName string, snapshot *Snapshot, account uint32) (string, error) {
	dependency, err := FormatViewDependencyKey(databaseName, viewName, snapshot)
	if err != nil {
		return "", err
	}
	return viewPrivilegeKeyPrefix + strconv.FormatUint(uint64(account), 10) + "." +
		base64.RawURLEncoding.EncodeToString([]byte(dependency)), nil
}

// ParseViewPrivilegeKey decodes an account-qualified view edge.
func ParseViewPrivilegeKey(key string) (string, string, *Snapshot, uint32, bool, error) {
	if !strings.HasPrefix(key, viewPrivilegeKeyPrefix) {
		return "", "", nil, 0, false, nil
	}
	accountString, encoded, ok := strings.Cut(key[len(viewPrivilegeKeyPrefix):], ".")
	if !ok || accountString == "" || encoded == "" {
		return "", "", nil, 0, true, moerr.NewInternalErrorNoCtx("invalid view privilege key")
	}
	account, err := strconv.ParseUint(accountString, 10, 32)
	if err != nil {
		return "", "", nil, 0, true, err
	}
	dependency, err := base64.RawURLEncoding.DecodeString(encoded)
	if err != nil || !IsStructuredViewDependencyKey(string(dependency)) {
		return "", "", nil, 0, true, moerr.NewInternalErrorNoCtx("invalid view privilege dependency")
	}
	database, view, snapshot, err := ParseViewDependencyKey(string(dependency))
	return database, view, snapshot, uint32(account), true, err
}

// FormatViewKeyWithSnapshot appends snapshot information to a view key for privilege checks.
func FormatViewKeyWithSnapshot(viewKey string, snapshot *Snapshot) string {
	if !IsSnapshotValid(snapshot) || snapshot.TS == nil {
		return viewKey
	}
	return fmt.Sprintf("%s%s%d", viewKey, ViewSnapshotKeySuffix, snapshot.TS.PhysicalTime)
}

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
	if !IsStructuredViewDependencyKey(viewKey) {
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

type CompilerContext interface {
	// Default database/schema in context
	DefaultDatabase() string
	// check if database exist
	DatabaseExists(name string, snapshot *Snapshot) bool
	// get table definition by database/schema
	Resolve(schemaName string, tableName string, snapshot *Snapshot) (*ObjectRef, *TableDef, error)
	// get index table definition by an ObjectRef, will skip unnecessary subscription check
	ResolveIndexTableByRef(ref *ObjectRef, tblName string, snapshot *Snapshot) (*ObjectRef, *TableDef, error)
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

	// An empty path with no error identifies a verified legacy zero-row result.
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
	qry   *Query
	rules []Rule
	ctx   CompilerContext
}

type ViewData struct {
	Stmt                    string
	DefaultDatabase         string
	SQLMode                 *string `json:"sql_mode,omitempty"`
	SecurityType            string  `json:"security_type,omitempty"`
	NaturalJoinStarOrder    bool    `json:"natural_join_star_order,omitempty"`
	RightJoinUsingStarOrder bool    `json:"right_join_using_star_order,omitempty"`
	// Absent on released views. Only newly authored views opt in.
	IntegerCastDiagnostics   bool `json:"integer_cast_diagnostics,omitempty"`
	FreshEpochSemantics      bool `json:"fresh_epoch_semantics,omitempty"`
	JSONStringScalarEquality bool `json:"json_string_scalar_equality,omitempty"`
}

// ViewBindingMode applies to one view body, including filters and joins.
// Its zero value is for newly authored SQL. Restore carries the saved mode
// through both dependency discovery and execution of CREATE VIEW.
type ViewBindingMode struct {
	LegacyRightJoinUsingStar bool
	LegacyNaturalJoinStar    bool
	LegacyIntegerCast        bool
	LegacyEpoch              bool
	LegacyJSONStringEquality bool
}

// BindingMode preserves the semantics of views that predate each opt-in.
func (v ViewData) BindingMode() ViewBindingMode {
	return ViewBindingMode{
		LegacyRightJoinUsingStar: !v.RightJoinUsingStarOrder,
		LegacyNaturalJoinStar:    !v.NaturalJoinStarOrder,
		LegacyIntegerCast:        !v.IntegerCastDiagnostics,
		LegacyEpoch:              !v.FreshEpochSemantics,
		LegacyJSONStringEquality: !v.JSONStringScalarEquality,
	}
}

type QueryBuilder struct {
	viewDependencySnapshot           *Snapshot
	resolveRestoreViewSubscription   func(string) (*SubscriptionMeta, error)
	viewBindingMode                  ViewBindingMode
	activeViews                      map[string]struct{}
	queryPublication                 *queryPublicationBinding
	queryPublicationOutputs          map[int32][]*plan.QueryPublicationResultColumn
	queryPublicationEnumOrdinals     map[[2]int32]*plan.QueryPublicationResultColumn
	queryPublicationBoundaries       map[int32]queryPublicationBoundary
	queryPublicationJoinRewritesDone bool
	qry                              *plan.Query
	compCtx                          CompilerContext
	publishedViews                   *publishedViewBuild
	showMetadata                     *showMetadataRewrite
	// A duplicate-update clause with no possible conflict is bound only for
	// validation. Its parameters still belong to the prepared statement.
	odkuValidationParams map[int32]*plan.Expr
	// Generated PK, UNIQUE and old-row lookups for a single VALUES row.
	singleRowODKUProbes map[int32]bool
	// Only these MARK consumers reduce UNKNOWN to false before MATCH SIMPLE.
	nullableInsertFKMarks map[int32]bool

	// A write admitted by its row-local shape cannot fall back to a UDF.
	roleRuleRowLocalWrite bool
	// Legacy DML can optimize its input as a SELECT before attaching
	// the write operators. Its conversions still run under write rules.
	legacyDMLSource bool
	// A statement's string literals use the connection collation at bind time.
	connectionCollation           uint8
	connectionCollationResolved   bool
	bindingSetExpression          bool
	hasCorrelatedSet              bool
	hasUntrackedSessionDependency bool

	ctxByNode                        []*BindContext
	windowValidationScans            []*plan.Node
	correlatedDerivedSetBoundary     map[int32]struct{}
	distinctPageUnions               []int32
	setProbeGroups                   map[int32]plan.Node_JoinType
	flattenedCorrelatedSets          map[int32]flattenedCorrelatedSet
	nameByColRef                     map[[2]int32]string
	protectedScans                   map[int32]int
	projectSpecialGuards             map[int32]*specialIndexGuard
	indexOwnerProbes                 map[int32]indexOwnerProbe
	vectorCandidateAuto              *vectorCandidateAutoSummary
	mysqlSpecialStorageByDisplayNode map[[2]int32]int32
	indexHintsByScan                 map[int32]*indexHintSet
	indexHintOwnerByNode             map[int32]int32
	groupingProjections              map[*plan.Node]bool
	preserveSinkProjection           map[int32]struct{}
	preserveLockProjection           map[int32]struct{}
	preservePreInsertProjection      map[int32]struct{}
	preserveInsertProjection         map[int32]struct{}
	preserveScanProjection           map[int32]struct{}
	positionalSinkScans              map[int32]struct{}
	rowBoundFilters                  map[int32]struct{}
	repeatedUpdateStats              map[int32]repeatedUpdateStatsHint
	equalityRowBounds                map[*plan.Expr]float64

	// Domain metadata is reused only while this statement is being planned.
	enumDomains    map[enumDomainKey]*enumDomainInfo
	lastEnumDomain *enumDomainInfo

	tag2Table  map[int32]*TableDef
	tag2NodeID map[int32]int32

	nextBindTag                 int32
	nextMsgTag                  int32
	nextSQLUdfCallID            uint64
	udfResolutionCount          uint64
	udfExpansionDepth           uint32
	zeroScalarRewriteGeneration uint64
	// Tracks source retention even when the carrier is already present.
	zeroScalarRetentionGeneration uint64
	hasZeroScalarSourceCandidate  bool
	zeroScalarPrivilegeScans      []*plan.Node
	zeroScalarPrivilegeSources    map[int32]struct{}
	zeroScalarRequiredLiveSources map[int32]zeroScalarLiveRequirement
	zeroScalarRootCtx             *BindContext
	zeroScalarScanIDs             []int32

	// SQL_CALC_FOUND_ROWS 不允许新增会提前截断原关系的候选改写。
	sqlCalcFoundRows       bool
	isPrepareStatement     bool
	mysqlCompatible        bool
	mysqlFullGroupByCompat bool
	noUnsignedSubtraction  bool
	noBackslashEscapes     bool
	isForUpdate            bool // if it's a query plan for update
	inLockingSelect        bool // includes enclosing SELECTs while binding nested queries
	isRestore              bool
	isRestoreByTs          bool
	isSkipResolveTableDef  bool
	skipStats              bool
	isInsertIgnore         bool // INSERT IGNORE: over-length CHAR/VARCHAR writes are truncated instead of rejected

	// Only a SELECT can request expression warnings independently of the
	// write policy. Legacy DML also starts with a Query_SELECT plan.
	collectSelectWarnings bool

	deleteStreams map[uint64]deleteStream

	// spill memory for aggregate function
	aggSpillMem int64

	// spill memory for join
	joinSpillMem int64

	// spill memory for sort / merge order
	sortSpillMem int64

	optimizerHints *OptimizerHints

	// optimizationHistory records key optimization steps for debugging remap errors
	// Only records when optimizations actually change the plan structure
	optimizationHistory []string

	// Irregular index (IVF/fulltext) synchronous maintenance for the modern DML
	// path. The modern dedup+MULTI_UPDATE handles the base table and regular
	// indexes (1:1 row mapping); irregular indexes need computed 1:N maintenance
	// (tokenize / nearest-centroid) that cannot fit the UpdateCtx model. So the
	// new-row image is materialized into irregularMaintSourceStep, and the
	// maintenance sub-plans are appended after createQuery() (post-optimizer
	// form), mirroring how regular insert maintenance is built.
	//
	// For ON DUPLICATE KEY UPDATE the conflicting rows must also drop their old
	// index entries: irregularMaintDeleteStep holds the original PK separately
	// from the final image. It is -1 (unset)
	// for plain INSERT/LOAD where no old rows exist.
	irregularMaintSourceStep int32
	irregularMaintDeleteStep int32
	// Applies only to new entries. The same source can carry delete-only rows.
	irregularMaintInsertFilter *plan.Expr
	// The tagged original-PK reference survives pruning until the source SINK
	// resolves it to its child's physical output position. SINK's own projection
	// is metadata; the compiler dispatches the child batch unchanged.
	irregularMaintDeletePkRef [2]int32
	irregularMaintDeletePkPos int32
	irregularMaintDeletePkTyp plan.Type
	irregularMaintIndexes     []*plan.IndexDef
	fkWriters                 []dmlPlanCtx
	irregularMaintTableDef    *plan.TableDef
	irregularMaintObjRef      *plan.ObjectRef
	irregularMaintSkipInsert  bool

	// DML RETURNING consumes an attempt-local row image from a dedicated sink.
	// The mutation plan and the returning projection use independent SINK_SCAN
	// readers, so index/FK side-effect branches cannot multiply returned rows.
	returningSourceStep int32
	returningRequested  bool
	returningTableDef   *plan.TableDef
	returningObjRef     *plan.ObjectRef
	returningTableName  string
	returningAlias      string
	returningColPos     map[string]int32
	// sinkColRef maps logical SINK output positions to compact SINK metadata.
	// It does not describe the physical child batch emitted by compileSink;
	// late irregular-index readers use irregularMaintDeletePkCol for that.
	sinkColRef map[[2]int32]int

	// cteRefs contains only non-recursive CTEs that were actually bound. It is
	// populated lazily so unused CTE bodies retain their existing lazy-binding
	// semantics.
	cteRefs []*CTERef
}

// userVariableTypeResolver gives the planner the session variable's type at
// the statement boundary. Execution still reads the current value.
type userVariableTypeResolver interface {
	ResolveUserVariableType(name string) (vector.PrepareParamKind, uint8, bool, error)
}

type connectionCollationResolver interface {
	ResolveConnectionCollation() (uint8, bool, error)
}

type indexOwnerProbe struct {
	keyCol   int32
	ownerCol int32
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
	printShuffle               int
	skipDedup                  int
}

type CTERef struct {
	isRecursive    bool
	ast            *tree.CTE
	maskedCTEs     map[string]bool
	snapshot       *Snapshot
	declarationCtx *BindContext
	occurrences    []cteOccurrence
	hasNestedRef   bool
	hasNestedUse   bool
}

type cteOccurrence struct {
	rootID       int32
	rootTag      int32
	ctx          *BindContext
	headings     []string
	types        []plan.Type
	isCorrelated bool
}

type CteBindState struct {
	cte                    *CTERef
	cteBindType            int
	recScanNodeId          int32
	recursiveRefQueryBlock *BindContext
}

func (state CteBindState) masked(name string) bool {
	if state.cte == nil {
		return false
	} else {
		_, ok := state.cte.maskedCTEs[name]
		return ok
	}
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

// memberConsumer determines which representation can leave a SELECT block.
type memberConsumer uint8

const (
	projectedMember memberConsumer = iota // includes the original row images used for writes
	derivedMember                         // the output becomes a table in another query block
	scalarMember
	quantifiedMember
	unionAllMember // a branch that can receive an outer filter
)

type BindContext struct {
	// Working projections retain their declared scale for consumers that
	// materialize a value, including text conversion and client output.
	division         divisionContext
	quotients        projectedQuotients
	decimalOrderKeys map[*Expr]*Expr
	// The two CI collations share a physical type. Keep explicit choices
	// (including general_ci overriding Unicode) and set output identities
	// local to the query binder.
	unicodeCIOverrides map[*Expr]bool
	materializedWindow bool
	insertAlias        *insertRowAlias
	// Structural scopes inherit their SELECT. Subqueries start a new one.
	queryBlockOwner  *BindContext
	queryPublication bool
	binder           Binder
	publishedView    *publishedViewScope
	// The stored SQL of a subscribed view uses the publisher's table qualifiers.
	viewSubscription *ObjectRef
	// repeatedUpdateRole is set only while binding one repeated-target UPDATE
	// role. Correlated binders reach it through the ordinary parent binder.
	repeatedUpdateRole *repeatedUpdateRole
	// repeatedUpdateAssignments is present only on the match query for a
	// repeated-target UPDATE. Its assignment slots are evaluated later, once
	// each target role has selected a complete joined row.
	repeatedUpdateAssignments *repeatedUpdateAssignments

	// mysqlSpecialOrderTypes records the storage type behind a visible ENUM/SET
	// display value.  It is planner-local semantic provenance: only a pure
	// display projection (or a pure column passthrough of one) may populate it.
	// A present key with a nil value explicitly suppresses provenance when a
	// multi-input construct proves the originating display contract unsafe.
	// The generated plan consumes the provenance by materializing an ordinary
	// numeric sort expression, so this metadata never crosses the plan wire.
	mysqlSpecialOrderTypes map[int32]*plan.Type
	// compoundOrderInputTag identifies the set output while binding its ORDER BY.
	compoundOrderInputTag int32

	//cteByName saves all cte definitions in the current stmt
	cteByName map[string]*CTERef
	//cteState records state of binding cte
	cteState                     CteBindState
	sliding                      bool
	explicitSliding              bool
	isDistinct                   bool
	normalizeGroupingSetDistinct bool
	isCorrelated                 bool
	unpagedQuantifiedSingleton   bool
	memberConsumer               memberConsumer
	existenceOnly                bool
	witnessJoin                  bool
	hasSingleRow                 bool
	isGroupingSet                bool

	// Record a pre-group reference on the subquery that requested it.
	// Sibling subqueries, even in the same argument, can use other inputs.
	bindingSubquery         *BindContext
	allowDeepNotExists      bool
	deepNotExistsCandidates []deepNotExistsCandidate
	deepExistenceInput      bool
	aggregateInputRebound   bool

	//cteName denotes the alias of this BindContext.
	//it may be from view name, cte name or subquery name
	cteName string
	// Exposed SQL database for an expanded view or remapped base table.
	cteDatabase string
	//cte in binding or bound already
	boundCtes map[string]*CTERef
	headings  []string

	groupTag         int32
	aggregateTag     int32
	projectTag       int32
	resultTag        int32
	sinkTag          int32
	windowTag        int32
	timeTag          int32
	timeBoundaryType *plan.Type
	sampleTag        int32

	groups     []*plan.Expr
	aggregates []*plan.Expr
	projects   []*plan.Expr
	results    []*plan.Expr
	windows    []*plan.Expr
	times      []*plan.Expr

	// Positions of bare ENUM/SET group keys whose labels are rendered on read.
	memberStorageGroups map[int32]bool

	// Visible member columns and their representative ordinal or bitmap slots.
	mysqlSpecialRawProjectPositions map[int32]int32

	// A scalar projecting another scalar can forward a member label but
	// cannot expose its ordinal or bitmap to a relation consumer.
	projectsScalarMemberLabel bool

	groupByAst      map[string]int32
	groupAstByPos   map[int32]tree.Expr // registered group expressions by output position
	groupByParamAst map[string]int32
	aggregateByAst  map[string]int32
	sampleByAst     map[string]int32
	windowByAst     map[string]int32
	projectByExpr   map[string]int32
	timeByAst       map[string]int32

	// Track independent GROUP_CONCAT invocations, including references through aliases.
	groupConcatByExpr map[*tree.FuncExpr]int32

	projectColByAst map[string]int32

	projectByAst []SelectField

	numericProjectionTypes          []Type
	numericTableProjectionTypes     map[string][]Type
	numericTableProjectionAmbiguous map[string][]bool
	numericCteByName                map[string]*tree.CTE

	aliasMap       map[string]*aliasItem
	aliasFrequency map[string]int
	outerAliasRefs int // uses of this SELECT's aliases by nested queries

	bindings       []*Binding
	bindingByTag   map[int32]*Binding //rel_pos
	bindingByTable map[string]*Binding
	bindingByCol   map[string]*Binding
	// whereFilters keeps the complete bound WHERE domain while correlated
	// subqueries are being flattened. It is cleared/replaced with the
	// flattened filters once the walk is complete.
	whereFilters []*plan.Expr
	// Original bare-marker equalities keyed by the specialized WHERE expression.
	// Local to this bind, never retained in the executable plan.
	logicalEqualities map[*Expr]*Expr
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
	zeroScalarRootNodeID     int32
	// zeroScalarRewriteInPlan records that this query block contains a correlated LIMIT 0 rewrite.
	// A SQL UDF may discard a bound argument and thereby make the rewritten source unreachable.
	zeroScalarRewriteInPlan bool

	// for join tables
	bindingTree *BindingTreeNode

	parent *BindContext

	defaultDatabase string

	// sample function related.
	sampleFunc SampleFuncCtx

	snapshot *Snapshot
	// all view keys(dbName#viewName)
	views []string
	// viewChain tracks view lineage for the current bind context.
	viewChain []string
	// directView tracks the outermost view referenced by the user.
	directView string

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
	BindPredicate(tree.Expr, int32, bool) (*plan.Expr, error)
	BindExpr(tree.Expr, int32, bool) (*plan.Expr, error)
	BindColRef(*tree.UnresolvedName, int32, bool) (*plan.Expr, error)
	BindAggFunc(string, *tree.FuncExpr, int32, bool) (*plan.Expr, error)
	BindWinFunc(string, *tree.FuncExpr, int32, bool) (*plan.Expr, error)
	BindSubquery(*tree.Subquery, bool) (*plan.Expr, error)
	BindTimeWindowFunc(string, *tree.FuncExpr, int32, bool) (*plan.Expr, error)
	GetContext() context.Context
}

// A standalone quotient has its declared scale. Inside an expression the
// binder retains guard digits and the declared result type.
type divisionContext struct {
	working bool
	display map[*Expr]divisionDisplay
}

type divisionDisplay struct {
	typ Type
	// Preserve operands before coercion for scale-sensitive consumers.
	// Only IF and CASE also render each arm at its own display scale.
	inputs     []*Expr
	renderArms bool
	selectedScale
}

// Retain a scale expression only while different rows can need different
// precision. Once every branch reaches the vector scale, discard it.
type selectedScale struct {
	digits  *Expr
	minimum int32
}

// Keep display and working precision together across query blocks.
// Positions survive flattening, unlike the original expression pointers.
type projectedQuotients struct {
	columns    map[int32]divisionDisplay
	filterOnly bool
}

type baseBinder struct {
	sysCtx                           context.Context
	builder                          *QueryBuilder
	ctx                              *BindContext
	impl                             Binder
	boundCols                        []boundColumn
	numericParamType                 *Type
	numericSubqueryTarget            *Type
	quantifiedRight                  *tree.Subquery
	numericFunctionTarget            bool
	allowCanonicalNameConstValueCast bool
	bindRawMySQLSpecialType          bool
	division                         divisionContext
}

type boundColumn struct {
	name      string
	relation  int32
	columnPos int32
}

type DefaultBinder struct {
	baseBinder
	defaultTable     *plan.TableDef // target of DEFAULT(column) in VALUES
	typ              Type
	cols             []string
	storedEnumDomain *storedEnumDomain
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
	scanTag   int32
	selectTag int32
	tableDef  *plan.TableDef
}

type TableBinder struct {
	baseBinder
	allowSubquery bool
}

type WhereBinder struct {
	baseBinder
	condition tree.Expr
}

type GroupBinder struct {
	groupByOrdinal bool
	baseBinder
	selectList        tree.SelectExprs
	projectionExprPos int32
}

type HavingBinder struct {
	baseBinder
	rowAlias     *aliasItem
	insideAgg    bool
	rollupHaving bool
}

type ProjectionBinder struct {
	baseBinder
	clientProjection  bool
	orderAggregates   map[*tree.FuncExpr]int32
	havingBinder      *HavingBinder
	numericTargetType *Type
}

type OrderBinder struct {
	*ProjectionBinder
	selectList      tree.SelectExprs
	materialized    *distinctOrderBinder
	visibleProjects int
}

type LimitBinder struct {
	baseBinder
	isOffset bool // true when binding OFFSET value, false when binding LIMIT count
}

type PartitionBinder struct {
	baseBinder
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

type Binding struct {
	tag     int32
	nodeId  int32
	db      string
	table   string
	tableID uint64
	// Index backfill expressions consume the physical values of this binding.
	indexBackfillRaw bool
	// Planner-only Unicode comparison flags, aligned with cols when present.
	unicodeCI []bool
	// lower case: used for binding/lookup
	cols []string
	// original case: only for SELECT * display, must be same length as cols (or empty)
	originCols  []string
	colIsHidden []bool
	types       []*plan.Type
	// mysqlSpecialOrderTypes is aligned with cols. A non-nil entry means that
	// the string column is a pure display of the recorded ENUM/SET storage
	// type, and may therefore use definition-order semantics when ordered.
	mysqlSpecialOrderTypes []*plan.Type
	quotients              projectedQuotients
	refCnts                []uint
	// lower case
	colIdByName    map[string]int32
	isClusterTable bool
	defaults       []*plan.Default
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
	originalScanCols []*plan.ColDef
	step             int32
	node             *plan.Node
	tip              string
	colRefCnt        map[[2]int32]int
	colRefBool       map[[2]int32]bool
	sinkColRef       map[[2]int32]int
	remapping        *ColRefRemapping
	interRemapping   *ColRefRemapping
	srcExprIdx       int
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
