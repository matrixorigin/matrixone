// Copyright 2026 Matrix Origin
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

package frontend

import (
	"context"
	"fmt"
	"slices"
	"sort"
	"strings"
	"sync/atomic"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/defines"
	"github.com/matrixorigin/matrixone/pkg/fileservice"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/compile"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect/mysql"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	plan2 "github.com/matrixorigin/matrixone/pkg/sql/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function"
	pythonudf "github.com/matrixorigin/matrixone/pkg/udf/python"
	"github.com/matrixorigin/matrixone/pkg/util/json"
)

// cloneDatabaseSourceLoadHook observes the worker and owner boundaries after
// prefetch starts. Integration tests use it to hold a read across owner unwind;
// production never installs an observer.
var cloneDatabaseSourceLoadHook atomic.Pointer[func(context.Context, string, bool)]

// SetCloneDatabaseSourceLoadHookForTest installs a process-local observer. The
// reading event runs in the prefetch worker; the other event runs in the owner
// after its join defer is installed. Restore only after the statement exits.
func SetCloneDatabaseSourceLoadHookForTest(hook func(context.Context, string, bool)) func() {
	previous := cloneDatabaseSourceLoadHook.Load()
	if hook == nil {
		cloneDatabaseSourceLoadHook.Store(nil)
	} else {
		cloneDatabaseSourceLoadHook.Store(&hook)
	}
	return func() { cloneDatabaseSourceLoadHook.Store(previous) }
}

func fireCloneDatabaseSourceLoad(ctx context.Context, database string, reading bool) {
	if hook := cloneDatabaseSourceLoadHook.Load(); hook != nil {
		(*hook)(ctx, database, reading)
	}
}

type cloneDatabaseSource struct {
	defaults           *plan.DatabaseDefaults
	srcResolveDBName   string
	srcPrivilegeDBName string
	srcTblInfos        []*tableInfo
	userDefinedFuncs   []userDefinedFunctionDefinition
	storedProcedures   []storedProcedureDefinition
	graphs             []storedPropertyGraph
	viewMap            map[string]*tableInfo
	sortedFkTbls       []string
	fkTableMap         map[string]*tableInfo
	hasFkCycle         bool
	snapshot           *plan.Snapshot
	requestSnapshot    *plan.Snapshot
	opAccountId        uint32
	toAccountId        uint32
}

type cloneDatabaseAccountResolution struct {
	opAccountId uint32
	toAccountId uint32
	snapshot    *plan.Snapshot
}

// isCloneableCloneDatabaseTable is the single relation-kind policy for a
// database clone. External tables are catalog objects, but their data lives
// outside MatrixOne and the database-clone contract intentionally omits them.
func isCloneableCloneDatabaseTable(tblInfo *tableInfo) bool {
	return tblInfo != nil && !shouldSkipRestoreTableInBulk(tblInfo)
}

func (source cloneDatabaseSource) cloneableTableInfos() []*tableInfo {
	tables := make([]*tableInfo, 0, len(source.srcTblInfos))
	for _, table := range source.srcTblInfos {
		if isCloneableCloneDatabaseTable(table) {
			tables = append(tables, table)
		}
	}
	return tables
}

// sourceTableInfosForLifecycle contains every non-view source relation whose
// catalog row may be consulted after source collection. External tables stay
// in this set even though they are not cloneable: live DATA BRANCH clones
// re-plan views after advancing the timestamp, and that dependency planning
// reads the external relation metadata. The lifecycle fence must therefore
// cover the row without granting, accounting, or materializing the table.
func (source cloneDatabaseSource) sourceTableInfosForLifecycle() []*tableInfo {
	tables := make([]*tableInfo, 0, len(source.srcTblInfos))
	for _, table := range source.srcTblInfos {
		if table != nil && table.typ != view {
			tables = append(tables, table)
		}
	}
	return tables
}

func (source *cloneDatabaseSource) branchTableCount() int64 {
	var count int64
	for _, table := range source.cloneableTableInfos() {
		if table.typ != view && !isSequence(table) {
			count++
		}
	}
	return count
}

const (
	cloneRoutineFunctionKind    = "function"
	cloneRoutineProcedureKind   = "procedure"
	cloneDatabaseObjectNodeKind = "object"
)

type cloneRoutineReferences struct {
	tables     map[string]struct{}
	procedures map[string]struct{}
	functions  map[string]struct{}
}

type cloneDatabaseOmissionSet struct {
	objects    map[string]struct{}
	functions  map[string]struct{}
	procedures map[string]struct{}
}

type cloneDatabaseDependencyNode struct {
	kind string
	key  string
}

type cloneRoutineDependencyStatus uint8

const (
	cloneRoutineDependenciesInspected cloneRoutineDependencyStatus = iota
	cloneRoutineDependenciesOpaque
	cloneRoutineDependenciesUninspectable
)

func newCloneRoutineReferences() cloneRoutineReferences {
	return cloneRoutineReferences{
		tables:     make(map[string]struct{}),
		procedures: make(map[string]struct{}),
		functions:  make(map[string]struct{}),
	}
}

func cloneDatabaseObjectKey(databaseName, objectName string, lowerCaseTableNames int64) string {
	return genKey(
		tree.NewCStr(databaseName, lowerCaseTableNames).Compare(),
		tree.NewCStr(objectName, lowerCaseTableNames).Compare(),
	)
}

// cloneRoutineFamilyKey intentionally identifies a SQL routine family by kind,
// database, and name. The dependency walker does not resolve UDF overloads at
// every call site, so omitting one overload conservatively omits the whole
// same-name family instead of risking a copied overload that still references
// omitted metadata.
func cloneRoutineFamilyKey(kind, databaseName, routineName string, lowerCaseTableNames int64) string {
	return kind + KeySep + cloneDatabaseObjectKey(databaseName, routineName, lowerCaseTableNames)
}

func cloneDatabaseSourceObjectKey(source cloneDatabaseSource, tblInfo *tableInfo, lowerCaseTableNames int64) string {
	databaseName := tblInfo.dbName
	if databaseName == "" {
		databaseName = source.srcResolveDBName
	}
	return cloneDatabaseObjectKey(databaseName, tblInfo.tblName, lowerCaseTableNames)
}

func collectCloneFunctionReference(
	references *cloneRoutineReferences,
	defaultDBName string,
	lowerCaseTableNames int64,
) func(*tree.UnresolvedName) {
	return func(name *tree.UnresolvedName) {
		if name == nil || name.NumParts == 0 {
			return
		}
		databaseName := defaultDBName
		if name.NumParts >= 3 {
			databaseName = name.DbNameOrigin()
		} else if name.NumParts >= 2 {
			databaseName = name.TblNameOrigin()
		}
		references.functions[cloneRoutineFamilyKey(
			cloneRoutineFunctionKind, databaseName,
			name.ColNameOrigin(), lowerCaseTableNames,
		)] = struct{}{}
	}
}

func collectCloneViewDependencies(
	ctx context.Context,
	tblInfo *tableInfo,
	lowerCaseTableNames int64,
) (cloneRoutineReferences, error) {
	references := newCloneRoutineReferences()
	statements, err := parseViewCreateSQLForRestore(ctx, tblInfo, lowerCaseTableNames)
	if err != nil {
		return references, err
	}
	defer freeStatements(statements)
	if len(statements) != 1 {
		return references, moerr.NewInternalErrorNoCtxf(
			"clone view SQL for %s.%s produced %d statements",
			tblInfo.dbName, tblInfo.tblName, len(statements),
		)
	}
	createView, ok := statements[0].(*tree.CreateView)
	if !ok {
		return references, moerr.NewInternalErrorNoCtxf(
			"clone view SQL for %s.%s is %T, expected *tree.CreateView",
			tblInfo.dbName, tblInfo.tblName, statements[0],
		)
	}
	remapDbInSelect(createView.AsSource, remapDbContext{
		lowerCaseTableNames: lowerCaseTableNames,
		collectTableName: func(name *tree.TableName) {
			databaseName := tblInfo.dbName
			if name.ExplicitSchema {
				databaseName = string(name.SchemaName)
			}
			references.tables[cloneDatabaseObjectKey(
				databaseName, string(name.ObjectName), lowerCaseTableNames,
			)] = struct{}{}
		},
		collectFunctionName: collectCloneFunctionReference(
			&references, tblInfo.dbName, lowerCaseTableNames,
		),
	})
	return references, nil
}

// collectCloneDatabaseOmissionSet builds one closure over tables, views,
// functions, and procedures. A routine can depend on a view, and a view can
// depend on a routine; keeping these edges in one graph prevents either
// restoration order from publishing metadata whose dependency was omitted.
// Reverse edges let each omission propagate to its direct dependents once,
// rather than rescanning every object for every level of a dependency chain.
func collectCloneDatabaseOmissionSet(
	ctx context.Context,
	source cloneDatabaseSource,
	lowerCaseTableNames int64,
) (cloneDatabaseOmissionSet, error) {
	omissions := cloneDatabaseOmissionSet{
		objects:    make(map[string]struct{}),
		functions:  make(map[string]struct{}),
		procedures: make(map[string]struct{}),
	}
	dependents := make(map[cloneDatabaseDependencyNode]map[cloneDatabaseDependencyNode]struct{})
	queue := make([]cloneDatabaseDependencyNode, 0)

	enqueue := func(node cloneDatabaseDependencyNode) {
		var omissionsForKind map[string]struct{}
		switch node.kind {
		case cloneDatabaseObjectNodeKind:
			omissionsForKind = omissions.objects
		case cloneRoutineFunctionKind:
			omissionsForKind = omissions.functions
		case cloneRoutineProcedureKind:
			omissionsForKind = omissions.procedures
		default:
			return
		}
		if _, alreadyOmitted := omissionsForKind[node.key]; alreadyOmitted {
			return
		}
		omissionsForKind[node.key] = struct{}{}
		queue = append(queue, node)
	}
	addDependency := func(dependent, dependency cloneDatabaseDependencyNode) {
		if dependents[dependency] == nil {
			dependents[dependency] = make(map[cloneDatabaseDependencyNode]struct{})
		}
		dependents[dependency][dependent] = struct{}{}
	}

	for _, tblInfo := range source.srcTblInfos {
		if tblInfo != nil && !isCloneableCloneDatabaseTable(tblInfo) {
			enqueue(cloneDatabaseDependencyNode{
				kind: cloneDatabaseObjectNodeKind,
				key:  cloneDatabaseSourceObjectKey(source, tblInfo, lowerCaseTableNames),
			})
		}
	}
	for _, tblInfo := range source.viewMap {
		if tblInfo != nil && tblInfo.unservable {
			enqueue(cloneDatabaseDependencyNode{
				kind: cloneDatabaseObjectNodeKind,
				key:  cloneDatabaseSourceObjectKey(source, tblInfo, lowerCaseTableNames),
			})
		}
	}
	if len(queue) == 0 {
		return omissions, nil
	}

	for _, tblInfo := range source.viewMap {
		if tblInfo == nil {
			continue
		}
		viewKey := cloneDatabaseSourceObjectKey(source, tblInfo, lowerCaseTableNames)
		dependencies, err := collectCloneViewDependencies(ctx, tblInfo, lowerCaseTableNames)
		if err != nil {
			return omissions, err
		}
		viewNode := cloneDatabaseDependencyNode{
			kind: cloneDatabaseObjectNodeKind,
			key:  viewKey,
		}
		for tableKey := range dependencies.tables {
			addDependency(viewNode, cloneDatabaseDependencyNode{
				kind: cloneDatabaseObjectNodeKind,
				key:  tableKey,
			})
		}
		for functionKey := range dependencies.functions {
			addDependency(viewNode, cloneDatabaseDependencyNode{
				kind: cloneRoutineFunctionKind,
				key:  functionKey,
			})
		}
		for procedureKey := range dependencies.procedures {
			addDependency(viewNode, cloneDatabaseDependencyNode{
				kind: cloneRoutineProcedureKind,
				key:  procedureKey,
			})
		}
	}

	addRoutineDependencies := func(
		routineNode cloneDatabaseDependencyNode,
		references cloneRoutineReferences,
		status cloneRoutineDependencyStatus,
	) {
		if status == cloneRoutineDependenciesUninspectable {
			enqueue(routineNode)
		}
		for tableKey := range references.tables {
			addDependency(routineNode, cloneDatabaseDependencyNode{
				kind: cloneDatabaseObjectNodeKind,
				key:  tableKey,
			})
		}
		for functionKey := range references.functions {
			addDependency(routineNode, cloneDatabaseDependencyNode{
				kind: cloneRoutineFunctionKind,
				key:  functionKey,
			})
		}
		for procedureKey := range references.procedures {
			addDependency(routineNode, cloneDatabaseDependencyNode{
				kind: cloneRoutineProcedureKind,
				key:  procedureKey,
			})
		}
	}
	for _, definition := range source.userDefinedFuncs {
		references, status, err := collectCloneRoutineReferences(
			ctx, definition.body, definition.lang, definition.sqlMode,
			source.srcResolveDBName, lowerCaseTableNames, true,
		)
		if err != nil {
			return omissions, err
		}
		addRoutineDependencies(cloneDatabaseDependencyNode{
			kind: cloneRoutineFunctionKind,
			key: cloneRoutineFamilyKey(
				cloneRoutineFunctionKind, source.srcResolveDBName, definition.name, lowerCaseTableNames,
			),
		}, references, status)
	}
	for _, definition := range source.storedProcedures {
		references, status, err := collectCloneRoutineReferences(
			ctx, definition.body, definition.lang, definition.sqlMode,
			source.srcResolveDBName, lowerCaseTableNames, false,
		)
		if err != nil {
			return omissions, err
		}
		addRoutineDependencies(cloneDatabaseDependencyNode{
			kind: cloneRoutineProcedureKind,
			key: cloneRoutineFamilyKey(
				cloneRoutineProcedureKind, source.srcResolveDBName, definition.name, lowerCaseTableNames,
			),
		}, references, status)
	}

	for len(queue) > 0 {
		node := queue[0]
		queue = queue[1:]
		for dependent := range dependents[node] {
			enqueue(dependent)
		}
	}
	return omissions, nil
}

func applyCloneDatabaseOmissionSet(
	source *cloneDatabaseSource,
	omissions cloneDatabaseOmissionSet,
	lowerCaseTableNames int64,
) {
	filteredFunctions := make([]userDefinedFunctionDefinition, 0, len(source.userDefinedFuncs))
	for _, definition := range source.userDefinedFuncs {
		key := cloneRoutineFamilyKey(
			cloneRoutineFunctionKind, source.srcResolveDBName, definition.name, lowerCaseTableNames,
		)
		if _, skipped := omissions.functions[key]; !skipped {
			filteredFunctions = append(filteredFunctions, definition)
		}
	}
	filteredProcedures := make([]storedProcedureDefinition, 0, len(source.storedProcedures))
	for _, definition := range source.storedProcedures {
		key := cloneRoutineFamilyKey(
			cloneRoutineProcedureKind, source.srcResolveDBName, definition.name, lowerCaseTableNames,
		)
		if _, skipped := omissions.procedures[key]; !skipped {
			filteredProcedures = append(filteredProcedures, definition)
		}
	}
	filteredViews := make(map[string]*tableInfo, len(source.viewMap))
	for key, view := range source.viewMap {
		if view == nil {
			continue
		}
		viewKey := cloneDatabaseSourceObjectKey(*source, view, lowerCaseTableNames)
		if _, skipped := omissions.objects[viewKey]; !skipped {
			filteredViews[key] = view
		}
	}
	source.userDefinedFuncs = filteredFunctions
	source.storedProcedures = filteredProcedures
	source.viewMap = filteredViews
}

func collectCloneRoutineReferences(
	ctx context.Context,
	body string,
	lang string,
	sqlMode string,
	srcDBName string,
	lowerCaseTableNames int64,
	isFunction bool,
) (cloneRoutineReferences, cloneRoutineDependencyStatus, error) {
	references := newCloneRoutineReferences()
	if body, ok, err := plan2.DecodeRefBody(lang, body); ok {
		// An aggregate or a callback table function names each UDF it calls
		// by database and name.
		if err != nil {
			return references, cloneRoutineDependenciesUninspectable, err
		}
		body.References(func(_ string, ref *plan2.UdaFuncRef) bool {
			references.functions[cloneRoutineFamilyKey(
				cloneRoutineFunctionKind, ref.Db, ref.Name, lowerCaseTableNames,
			)] = struct{}{}
			return true
		})
		return references, cloneRoutineDependenciesInspected, nil
	}
	if !strings.EqualFold(lang, string(tree.SQL)) {
		if isFunction {
			// Non-SQL UDFs are persisted as opaque bodies. Imported packages are
			// rejected by validateCloneUserDefinedFunctions before this graph is
			// built; accepted inline UDFs do not contain SQL relation metadata for
			// this walker to inspect.
			return references, cloneRoutineDependenciesOpaque, nil
		}
		return references, cloneRoutineDependenciesUninspectable, nil
	}

	if isFunction {
		body, _ = function.DecodeSQLUdfBody(body)
	} else {
		body, _, _ = function.DecodeSQLProcedurePolicy(body)
	}
	statements, parseAsExpression, err := parseCloneRoutineBody(ctx, body, sqlMode, lowerCaseTableNames, isFunction)
	if err != nil {
		if parseAsExpression {
			// Preserve historical scalar metadata that cannot be parsed and
			// let the caller omit it if the clone already omits a relation.
			return references, cloneRoutineDependenciesUninspectable, nil
		}
		return references, cloneRoutineDependenciesUninspectable, err
	}
	defer freeStatements(statements)

	unsupported := false
	remappable := remapDbInStatements(statements, remapDbContext{
		lowerCaseTableNames:   lowerCaseTableNames,
		unsupported:           &unsupported,
		rejectUseStateChanges: true,
		collectTableName: func(name *tree.TableName) {
			databaseName := srcDBName
			if name.ExplicitSchema {
				databaseName = string(name.SchemaName)
			}
			references.tables[cloneDatabaseObjectKey(
				databaseName, string(name.ObjectName), lowerCaseTableNames,
			)] = struct{}{}
		},
		collectProcedureName: func(name *tree.ProcedureName) {
			databaseName := srcDBName
			if name.Name.ExplicitSchema {
				databaseName = string(name.Name.SchemaName)
			}
			references.procedures[cloneRoutineFamilyKey(
				cloneRoutineProcedureKind, databaseName,
				string(name.Name.ObjectName), lowerCaseTableNames,
			)] = struct{}{}
		},
		collectFunctionName: collectCloneFunctionReference(
			&references, srcDBName, lowerCaseTableNames,
		),
	})
	if !remappable || unsupported {
		return references, cloneRoutineDependenciesUninspectable, nil
	}
	return references, cloneRoutineDependenciesInspected, nil
}

// Read all definitions at the frontier established by the inventory SQL. RC
// clone admission makes a separate call after locking to check for changes.
func getCloneDatabaseTableInfos(
	ctx context.Context,
	service string,
	bh BackgroundExec,
	snapshot *plan.Snapshot,
	database string,
) ([]*tableInfo, error) {
	tables, err := showFullTables(ctx, service, bh, snapshot, database, "")
	if err != nil {
		return nil, err
	}
	if back, ok := bh.(*backExec); ok {
		reader := back.backSes.GetShareTxnBackgroundExec(ctx, false)
		defer reader.Close()
		return getCreateSQLsForTableInfos(plan2.WithCloneSchemaDiscovery(ctx), service, reader, snapshot, tables)
	}
	return getCreateSQLsForTableInfos(ctx, service, bh, snapshot, tables)
}

func collectCloneDatabaseSource(
	ctx context.Context,
	ses *Session,
	bh BackgroundExec,
	stmt *tree.CloneDatabase,
	resolvedAccounts *cloneDatabaseAccountResolution,
) (cloneDatabaseSource, error) {
	source := cloneDatabaseSource{
		srcPrivilegeDBName: stmt.SrcDatabase.String(),
		viewMap:            make(map[string]*tableInfo),
	}

	var accounts cloneDatabaseAccountResolution
	if resolvedAccounts != nil {
		accounts = *resolvedAccounts
	} else {
		var err error
		if accounts, err = resolveCloneDatabaseAccounts(ctx, ses, bh, stmt); err != nil {
			return source, err
		}
	}
	if err := validateCloneDatabaseAccounts(ctx, accounts); err != nil {
		return source, err
	}
	// A subscription uses the publisher account to read physical objects, but
	// the caller's snapshot still names the subscriber's logical database.
	snapshot := accounts.snapshot
	requestSnapshot := snapshot
	if stmt.AtTsExpr == nil && cloneUsesCallerSISnapshot(ctx, ses) {
		// Catalog discovery belongs to the caller's SI view even when target
		// writes are owned by a private RC transaction.
		reader := ses.GetShareTxnBackgroundExec(ctx, false)
		defer reader.Close()
		bh = reader
	}

	srcDBName := stmt.SrcDatabase.String()
	subMeta, err := ses.GetTxnCompileCtx().GetSubscriptionMeta(srcDBName, snapshot)
	if err != nil {
		return source, err
	}
	if subMeta != nil {
		if subMeta.QueryDefinition != "" {
			return source, moerr.NewNotSupported(ctx, "cloning a query publication database")
		}
		srcDBName = subMeta.DbName
		if snapshot != nil {
			copy := *snapshot
			snapshot = &copy
			snapshot.Tenant = &plan.SnapshotTenant{TenantID: uint32(subMeta.AccountId)}
		} else {
			snapshot = &plan.Snapshot{
				Tenant: &plan.SnapshotTenant{TenantID: uint32(subMeta.AccountId)},
			}
		}
	}
	if err := validateCloneDatabaseSourceAccess(accounts.opAccountId, srcDBName); err != nil {
		return source, err
	}

	sourceExists, err := checkDatabaseExistsAtSnapshot(ctx, bh, snapshot, srcDBName)
	if err != nil {
		return source, err
	}
	if !sourceExists {
		return source, moerr.NewBadDB(ctx, srcDBName)
	}

	sourceAccountID, sourceTS := accounts.opAccountId, snapshotTimestamp(snapshot)
	if snapshot != nil {
		if snapshot.Tenant != nil {
			sourceAccountID = snapshot.Tenant.TenantID
		}
	}
	source.defaults, err = readDatabaseDefaultsForRestore(ctx, bh, srcDBName, sourceAccountID, sourceTS)
	if err != nil {
		return source, err
	}

	srcTblInfos, err := getCloneDatabaseTableInfos(ctx, ses.GetService(), bh, snapshot, srcDBName)
	if err != nil {
		return source, err
	}
	userDefinedFuncs, storedProcedures, err := getCloneDatabaseRoutineInfos(ctx, bh, snapshot, srcDBName, subMeta)
	if err != nil {
		return source, err
	}
	// Publications scope tables only, as for routines.
	if subMeta == nil {
		if source.graphs, err = loadStoredPropertyGraphs(ctx, bh, sourceTS, sourceAccountID, srcDBName); err != nil {
			return source, err
		}
	}
	fkDeps, err := getFkDeps(ctx, bh, snapshot, srcDBName, "")
	if err != nil {
		return source, err
	}
	schemaFkDeps, err := readTableDefinitionFKDeps(ctx, srcTblInfos, func(info *tableInfo, create *tree.CreateTable) {
		info.batchCloneIndexCatalog = compile.CloneIndexCatalogCanBatch(create)
		info.parallelClone = info.batchCloneIndexCatalog && create.PartitionOption == nil
	})
	if err != nil {
		return source, err
	}
	mergeFkDeps(fkDeps, schemaFkDeps)
	sortedFkTbls, hasFkCycle := cloneFkTableOrder(fkDeps)
	// FK ordering selects from this collection's logical objects. Re-querying
	// each dependency duplicates enumeration and SHOW CREATE work, and can
	// replace the definitions used to derive the dependency order.
	var fkSource *partialRestoreSource
	if len(sortedFkTbls) != 0 {
		fkSource = newPartialRestoreSource(srcTblInfos)
	}
	fkTableMap, err := getTableInfoMap(ctx, ses.GetService(), bh, snapshot, srcDBName, "", sortedFkTbls, fkSource)
	if err != nil {
		return source, err
	}

	for _, srcTbl := range srcTblInfos {
		if srcTbl.typ == view {
			source.viewMap[genKey(srcTbl.dbName, srcTbl.tblName)] = srcTbl
		}
	}

	source.srcResolveDBName = srcDBName
	source.srcTblInfos = srcTblInfos
	source.userDefinedFuncs = userDefinedFuncs
	source.storedProcedures = storedProcedures
	source.sortedFkTbls = sortedFkTbls
	source.fkTableMap = fkTableMap
	source.hasFkCycle = hasFkCycle
	source.snapshot = snapshot
	source.requestSnapshot = requestSnapshot
	source.opAccountId = accounts.opAccountId
	source.toAccountId = accounts.toAccountId
	return source, nil
}

// getCloneDatabaseRoutineInfos reads routine metadata that is not represented by
// mo_tables. Publications scope tables only, so a subscription clone must not
// query or copy publisher routine metadata.
func getCloneDatabaseRoutineInfos(
	ctx context.Context,
	bh BackgroundExec,
	snapshot *plan.Snapshot,
	dbName string,
	subMeta *plan.SubscriptionMeta,
) ([]userDefinedFunctionDefinition, []storedProcedureDefinition, error) {
	if subMeta != nil {
		return nil, nil, nil
	}
	userDefinedFuncs, err := getUserDefinedFunctionInfos(ctx, bh, snapshot, dbName)
	if err != nil {
		return nil, nil, err
	}
	if err := validateCloneUserDefinedFunctions(userDefinedFuncs); err != nil {
		return nil, nil, err
	}
	storedProcedures, err := getStoredProcedureInfos(ctx, bh, snapshot, dbName)
	if err != nil {
		return nil, nil, err
	}
	return userDefinedFuncs, storedProcedures, nil
}

// validateCloneUserDefinedFunctions rejects imported non-SQL UDFs before the
// target database is created. Their package object is not versioned with the
// catalog snapshot and transaction outcome, so copying it here would either
// make a historical clone depend on a deleted live object or leave ownership
// ambiguous after an unknown commit result.
func validateCloneUserDefinedFunctions(functions []userDefinedFunctionDefinition) error {
	for _, definition := range functions {
		if strings.EqualFold(definition.lang, string(tree.SQL)) {
			continue
		}

		var raw map[string]json.RawMessage
		if json.Unmarshal([]byte(definition.body), &raw) != nil {
			return moerr.NewNotSupportedNoCtxf(
				"CREATE DATABASE CLONE with malformed %s function %s is not supported",
				definition.lang,
				definition.name,
			)
		}
		var importedBody bool
		if value, ok := raw["import"]; ok {
			_ = json.Unmarshal(value, &importedBody)
		}
		if importedBody {
			return moerr.NewNotSupportedNoCtxf(
				"CREATE DATABASE CLONE with imported %s function %s is not supported: imported UDF packages are not snapshot-versioned",
				definition.lang,
				definition.name,
			)
		}
		if language := strings.ToLower(definition.lang); function.IsScriptLanguage(language) {
			if err := function.DecodeScriptRoutineBody(language, definition.body); err != nil {
				return moerr.NewNotSupportedNoCtxf(
					"CREATE DATABASE CLONE with unsupported %s function %s is not supported: %v",
					definition.lang,
					definition.name,
					err,
				)
			}
		}
		if strings.EqualFold(definition.lang, string(tree.PYTHON)) {
			if _, err := function.DecodePythonRoutineBody(definition.body); err != nil {
				return moerr.NewNotSupportedNoCtxf(
					"CREATE DATABASE CLONE with unsupported %s function %s is not supported: %v",
					definition.lang,
					definition.name,
					err,
				)
			}
		}
	}
	return nil
}

func getUserDefinedFunctionInfos(
	ctx context.Context,
	bh BackgroundExec,
	snapshot *plan.Snapshot,
	dbName string,
) ([]userDefinedFunctionDefinition, error) {
	rows, err := getDatabaseRoutineMetadataRows(
		ctx, bh, snapshot, dbName,
		"mo_catalog.mo_user_defined_function",
		"name, args, retType, body, language",
		0, 1, 2, 3, 4, 5,
	)
	if err != nil {
		return nil, err
	}

	functions := make([]userDefinedFunctionDefinition, len(rows))
	for i, row := range rows {
		argTypes, err := userDefinedFunctionArgumentTypesFromJSON(row[1])
		if err != nil {
			return nil, err
		}
		functions[i] = userDefinedFunctionDefinition{
			name:     row[0],
			args:     row[1],
			argTypes: argTypes,
			retType:  row[2],
			body:     row[3],
			lang:     row[4],
			sqlMode:  row[5],
			dbName:   dbName,
		}
	}
	if err = fillTableUdfReturnDescriptors(ctx, bh, snapshot, dbName, functions); err != nil {
		return nil, err
	}
	return functions, nil
}

// fillTableUdfReturnDescriptors copies the columns of table functions, which
// only their return_descriptor holds. It reads that column only when the
// database has a table function: tenants that predate the revision catalog
// lack it.
func fillTableUdfReturnDescriptors(
	ctx context.Context,
	bh BackgroundExec,
	snapshot *plan.Snapshot,
	dbName string,
	functions []userDefinedFunctionDefinition,
) error {
	if !slices.ContainsFunc(functions, func(f userDefinedFunctionDefinition) bool {
		return plan2.IsTableUdfRetType(f.retType)
	}) {
		return nil
	}
	queryCtx := ctx
	sourceSnapshot := ""
	if snapshot != nil {
		if snapshot.TS != nil {
			sourceSnapshot = moTimestampSQL(*snapshot.TS)
		}
		if snapshot.Tenant != nil {
			queryCtx = defines.AttachAccountId(queryCtx, snapshot.Tenant.TenantID)
		}
	}
	rows, err := getStringColsList(queryCtx, bh, fmt.Sprintf(
		"select name, args, return_descriptor from mo_catalog.mo_user_defined_function%s where db = %s and retType like 'TABLE(%%'",
		sourceSnapshot, quoteSQLStringLiteral(dbName)), 0, 1, 2)
	if err != nil {
		return err
	}
	descriptors := make(map[[2]string]string, len(rows))
	for _, row := range rows {
		descriptors[[2]string{row[0], row[1]}] = row[2]
	}
	for i := range functions {
		if plan2.IsTableUdfRetType(functions[i].retType) {
			functions[i].returnDescriptor = descriptors[[2]string{functions[i].name, functions[i].args}]
		}
	}
	return nil
}

func getStoredProcedureInfos(
	ctx context.Context,
	bh BackgroundExec,
	snapshot *plan.Snapshot,
	dbName string,
) ([]storedProcedureDefinition, error) {
	rows, err := getDatabaseRoutineMetadataRows(
		ctx, bh, snapshot, dbName,
		"mo_catalog.mo_stored_procedure",
		"name, args, lang, body",
		0, 1, 2, 3, 4,
	)
	if err != nil {
		return nil, err
	}

	procedures := make([]storedProcedureDefinition, len(rows))
	for i, row := range rows {
		procedures[i] = storedProcedureDefinition{
			name:    row[0],
			args:    row[1],
			lang:    row[2],
			body:    row[3],
			sqlMode: row[4],
			dbName:  dbName,
		}
	}
	return procedures, nil
}

func getDatabaseRoutineMetadataRows(
	ctx context.Context,
	bh BackgroundExec,
	snapshot *plan.Snapshot,
	dbName string,
	catalogTable string,
	columns string,
	colIndices ...uint64,
) ([][]string, error) {
	queryCtx := ctx
	sourceSnapshot := ""
	if snapshot != nil {
		if snapshot.TS != nil {
			sourceSnapshot = moTimestampSQL(*snapshot.TS)
		}
		if snapshot.Tenant != nil {
			queryCtx = defines.AttachAccountId(queryCtx, snapshot.Tenant.TenantID)
		}
	}
	mode := "sql_mode"
	if sourceSnapshot != "" {
		account, err := defines.GetAccountId(queryCtx)
		if err != nil {
			return nil, err
		}
		mode, err = historicalRoutineSQLModeExpression(queryCtx, bh, strings.TrimPrefix(catalogTable, "mo_catalog."), sourceSnapshot, account)
		if err != nil {
			return nil, err
		}
	}
	sql := fmt.Sprintf("select %s, %s from %s%s", columns, mode, catalogTable, sourceSnapshot)
	sql += fmt.Sprintf(" where db = %s order by name", quoteSQLStringLiteral(dbName))
	return getStringColsList(queryCtx, bh, sql, colIndices...)
}

func restoreCloneDatabaseUserDefinedFunctions(
	ctx context.Context,
	bh BackgroundExec,
	tenant *TenantInfo,
	functions []userDefinedFunctionDefinition,
	dbName string,
	artifactFileServices ...fileservice.FileService,
) error {
	var artifactStore *pythonudf.FileArtifactStore
	if len(artifactFileServices) > 0 && artifactFileServices[0] != nil {
		var err error
		artifactStore, err = pythonudf.NewFileArtifactStore(
			artifactFileServices[0],
			pythonudf.DefaultMaxArtifactBytes,
		)
		if err != nil {
			return err
		}
	}
	for _, definition := range functions {
		definition.dbName = dbName
		if strings.EqualFold(definition.lang, string(tree.PYTHON)) {
			if artifactStore == nil {
				return moerr.NewNotSupportedNoCtx("Python artifact store is required to clone a current Python routine")
			}
			body, err := function.DecodePythonRoutineBody(definition.body)
			if err != nil {
				return moerr.NewInvalidInputNoCtxf("UNSUPPORTED_ROUTINE_VERSION: Python clone source is invalid: %v", err)
			}
			if _, err := artifactStore.Publish(ctx, uint64(tenant.GetTenantID()), body.Handler, body.Source); err != nil {
				return err
			}
		}
		if err := persistUserDefinedFunction(
			ctx, bh, tenant, tenant.GetDefaultRoleID(), definition, nil,
		); err != nil {
			return err
		}
	}
	return nil
}

// cloneTargetContext keeps same-account ownership and assigns cross-account
// creations to the target administrator. Override DDL ownership as well as the
// execution role: the request may carry a source-account DDL-owner provider.
// RESTORE uses its separate historical ownership contract, not this policy.
func cloneTargetContext(ctx context.Context, callerAccount, targetAccount uint32) context.Context {
	ctx = defines.AttachAccountId(ctx, targetAccount)
	if callerAccount == targetAccount {
		return ctx
	}
	userID, roleID := uint32(GetAdminUserId()), uint32(accountAdminRoleID)
	if targetAccount == sysAccountID {
		admin := getDefaultAccount()
		userID, roleID = admin.GetUserID(), admin.GetDefaultRoleID()
	}
	ctx = defines.AttachAccount(ctx, targetAccount, userID, roleID)
	return defines.AttachDDLOwnerRoleId(ctx, roleID)
}

// resolveCloneDatabaseRoutineTenant preserves the caller identity for a
// same-account clone and uses the target account's administrator identity for
// a cross-account clone. Routine metadata must not pair a target account with
// a source-account owner or definer.
func resolveCloneDatabaseRoutineTenant(
	ctx context.Context,
	bh BackgroundExec,
	caller *TenantInfo,
	targetAccountID uint32,
) (*TenantInfo, error) {
	if caller.GetTenantID() == targetAccountID {
		return caller, nil
	}
	if targetAccountID == sysAccountID {
		return getDefaultAccount(), nil
	}

	query := fmt.Sprintf(
		"select account_name, admin_name from mo_catalog.mo_account where account_id = %d",
		targetAccountID,
	)
	rows, err := getStringColsList(defines.AttachAccountId(ctx, sysAccountID), bh, query, 0, 1)
	if err != nil {
		return nil, err
	}
	if len(rows) != 1 {
		return nil, moerr.NewInternalErrorNoCtxf("target account %d has no administrator metadata", targetAccountID)
	}
	targetCtx := cloneTargetContext(ctx, caller.GetTenantID(), targetAccountID)
	return &TenantInfo{
		Tenant:        rows[0][0],
		User:          rows[0][1],
		DefaultRole:   accountAdminRoleName,
		TenantID:      targetAccountID,
		UserID:        defines.GetUserId(targetCtx),
		DefaultRoleID: defines.GetRoleId(targetCtx),
	}, nil
}

func restoreCloneDatabaseStoredProcedures(
	ctx context.Context,
	bh BackgroundExec,
	tenant *TenantInfo,
	procedures []storedProcedureDefinition,
	dbName string,
) error {
	for _, procedure := range procedures {
		procedure.dbName = dbName
		if err := upsertStoredProcedure(ctx, bh, tenant, procedure, false); err != nil {
			return err
		}
	}
	return nil
}

func rewriteCloneStoredProcedureBodies(
	ctx context.Context,
	procedures []storedProcedureDefinition,
	srcDBName string,
	dstDBName string,
	lowerCaseTableNames int64,
) ([]storedProcedureDefinition, error) {
	rewritten := slices.Clone(procedures)
	for i := range rewritten {
		if !strings.EqualFold(rewritten[i].lang, string(tree.SQL)) {
			continue
		}
		sql, magnitude, exactJSONDecimal := function.DecodeSQLProcedurePolicy(rewritten[i].body)
		body, err := rewriteCloneSQLRoutineBody(
			ctx,
			sql,
			rewritten[i].sqlMode,
			srcDBName,
			dstDBName,
			lowerCaseTableNames,
			false,
		)
		if err != nil {
			return nil, err
		}
		rewritten[i].body = function.EncodeSQLJSONDecimalBody(function.EncodeSQLRadixBody(body, magnitude), exactJSONDecimal)
	}
	return rewritten, nil
}

func rewriteCloneUserDefinedFunctionBodies(
	ctx context.Context,
	functions []userDefinedFunctionDefinition,
	srcDBName string,
	dstDBName string,
	lowerCaseTableNames int64,
) ([]userDefinedFunctionDefinition, error) {
	rewritten := slices.Clone(functions)
	for i := range rewritten {
		if body, ok, err := rewriteCloneRefBody(rewritten[i].lang, rewritten[i].body, srcDBName, dstDBName, lowerCaseTableNames); ok {
			if err != nil {
				return nil, err
			}
			rewritten[i].body = body
			continue
		}
		if !strings.EqualFold(rewritten[i].lang, string(tree.SQL)) {
			continue
		}
		body, err := rewriteCloneSQLFunctionBody(
			ctx,
			rewritten[i].body,
			rewritten[i].sqlMode,
			srcDBName,
			dstDBName,
			lowerCaseTableNames,
		)
		if err != nil {
			return nil, err
		}
		rewritten[i].body = body
	}
	return rewritten, nil
}

// rewriteCloneRefBody points the calls of the source database's UDFs of an
// aggregate or a callback table function, of language, at the target
// database's copies; ok is false for any other language.
func rewriteCloneRefBody(lang, raw, srcDBName, dstDBName string, lowerCaseTableNames int64) (_ string, ok bool, err error) {
	body, ok, err := plan2.DecodeRefBody(lang, raw)
	if !ok || err != nil {
		return raw, ok, err
	}
	src := tree.NewCStr(srcDBName, lowerCaseTableNames).Compare()
	changed := false
	body.References(func(_ string, ref *plan2.UdaFuncRef) bool {
		if tree.NewCStr(ref.Db, lowerCaseTableNames).Compare() == src {
			ref.Db, changed = dstDBName, true
		}
		return true
	})
	if !changed {
		return raw, true, nil
	}
	encoded, err := body.Encode()
	return encoded, true, err
}

func rewriteCloneSQLFunctionBody(
	ctx context.Context,
	body string,
	sqlMode string,
	srcDBName string,
	dstDBName string,
	lowerCaseTableNames int64,
) (string, error) {
	sql, nullOnNonFinite, magnitude, exactJSONDecimal := function.DecodeSQLUdfBodyPolicy(body)
	rewritten, err := plan2.RewriteSQLUdfBodyPreservingArguments(sql, sqlMode, dstDBName, func(protected string) (string, error) {
		return rewriteCloneSQLRoutineBody(ctx, protected, sqlMode, srcDBName, dstDBName, lowerCaseTableNames, true)
	})
	if err != nil {
		return "", err
	}
	if nullOnNonFinite {
		rewritten = function.EncodeSQLUdfBody(rewritten)
	}
	return function.WithSQLReturnsOf(
		body,
		function.EncodeSQLJSONDecimalBody(function.EncodeSQLRadixBody(rewritten, magnitude), exactJSONDecimal),
	), nil
}

func rewriteCloneSQLRoutineBody(
	ctx context.Context,
	body string,
	sqlMode string,
	srcDBName string,
	dstDBName string,
	lowerCaseTableNames int64,
	isFunction bool,
) (string, error) {
	if srcDBName == "" || srcDBName == dstDBName {
		return body, nil
	}

	stmts, parseAsExpression, err := parseCloneRoutineBody(ctx, body, sqlMode, lowerCaseTableNames, isFunction)
	if err != nil {
		if parseAsExpression {
			return body, nil
		}
		return "", err
	}
	defer freeStatements(stmts)

	options := []tree.FmtCtxOption{
		tree.WithSingleQuoteString(),
		tree.WithQuoteIdentifier(),
		tree.WithPreserveBinaryHexLiterals(),
		tree.WithPreserveIndexType(),
	}
	if mysql.ParseSQLModeFlags(sqlMode).Has(mysql.SQLModeNoBackslashEscapes) {
		options = append(options, tree.WithNoBackslashEscape())
	}
	original := formatCloneRoutineStatements(stmts, options...)
	if err := remapCloneRoutineStatements(
		ctx, stmts, map[string]string{srcDBName: dstDBName}, lowerCaseTableNames,
	); err != nil {
		return "", err
	}
	rewritten := formatCloneRoutineStatements(stmts, options...)
	if rewritten == original {
		return body, nil
	}
	if parseAsExpression {
		rewritten = strings.TrimPrefix(rewritten, "select ")
	}
	return rewritten, nil
}

func parseCloneRoutineBody(
	ctx context.Context, body, sqlMode string, lowerCaseTableNames int64, isFunction bool,
) (statements []tree.Statement, parseAsExpression bool, err error) {
	if isFunction {
		statements, _, queryBody, err := function.ParseSQLUdfBody(ctx, body, lowerCaseTableNames, sqlMode)
		return statements, !queryBody, err
	}
	statements, err = parsers.ParseWithSQLMode(ctx, dialect.MYSQL, body, lowerCaseTableNames, sqlMode)
	return statements, false, err
}

func formatCloneRoutineStatements(stmts []tree.Statement, options ...tree.FmtCtxOption) string {
	parts := make([]string, 0, len(stmts))
	for _, stmt := range stmts {
		if stmt != nil {
			parts = append(parts, tree.StringWithOpts(stmt, dialect.MYSQL, options...))
		}
	}
	return strings.Join(parts, "; ")
}

// validateCloneDatabaseSourceAccess preserves the clone privilege contract
// before source metadata lookup. System databases are only clone sources for
// sys; checking their existence first would expose them as missing to tenants.
func validateCloneDatabaseSourceAccess(opAccountID uint32, sourceDatabase string) error {
	if opAccountID != sysAccountID &&
		slices.Contains(catalog.SystemDatabases, strings.ToLower(sourceDatabase)) {
		return moerr.NewInternalErrorNoCtx("non-sys account cannot clone data from system database")
	}
	return nil
}

func resolveCloneDatabaseAccounts(
	ctx context.Context,
	ses *Session,
	bh BackgroundExec,
	stmt *tree.CloneDatabase,
) (cloneDatabaseAccountResolution, error) {
	opAccountId, toAccountId, snapshot, err := getOpAndToAccountId(
		ctx, ses, bh, stmt.ToAccountOpt, stmt.AtTsExpr,
	)
	if err != nil {
		return cloneDatabaseAccountResolution{}, err
	}
	return cloneDatabaseAccountResolution{
		opAccountId: opAccountId,
		toAccountId: toAccountId,
		snapshot:    snapshot,
	}, nil
}

func validateCloneDatabaseAccounts(
	ctx context.Context,
	accounts cloneDatabaseAccountResolution,
) error {
	if accounts.snapshot == nil && accounts.opAccountId != accounts.toAccountId {
		return moerr.NewInternalErrorNoCtxf("clone database between different accounts need a snapshot")
	}
	if accounts.opAccountId != sysAccountID && accounts.opAccountId != accounts.toAccountId {
		return moerr.NewInternalError(ctx, "only sys can clone table to another account")
	}
	return nil
}

func cloneFkTableOrder(fkDeps map[string][]string) (sortedTbls []string, hasCycle bool) {
	g := toposort{next: make(map[string][]string)}
	for key, deps := range fkDeps {
		g.addVertex(key)
		for _, depTbl := range deps {
			if key != depTbl {
				g.addEdge(depTbl, key)
			}
		}
	}

	sortedTbls, err := g.sort()
	if err == nil {
		return sortedTbls, false
	}

	// CREATE TABLE resolves forward foreign-key references while
	// foreign_key_checks is disabled. A deterministic order is sufficient for
	// a cyclic component because creating its later tables backfills those
	// references.
	sortedTbls = sortedTbls[:0]
	for key := range g.next {
		sortedTbls = append(sortedTbls, key)
	}
	sort.Strings(sortedTbls)
	return sortedTbls, true
}
