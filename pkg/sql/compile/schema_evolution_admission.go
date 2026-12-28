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

package compile

import (
	"context"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"sync"
	"unicode/utf8"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/cdc"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/pubsub"
	moruntime "github.com/matrixorigin/matrixone/pkg/common/runtime"
	"github.com/matrixorigin/matrixone/pkg/common/sqlquote"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/defines"
	"github.com/matrixorigin/matrixone/pkg/pb/lock"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/pb/timestamp"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/lockop"
	"github.com/matrixorigin/matrixone/pkg/sql/features"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	plan2 "github.com/matrixorigin/matrixone/pkg/sql/plan"
	"github.com/matrixorigin/matrixone/pkg/txn/client"
	"github.com/matrixorigin/matrixone/pkg/util/executor"
	"github.com/matrixorigin/matrixone/pkg/vm/engine"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
)

// SchemaEvolutionTarget identifies a physical user table (or destination table
// identity) to verify against unsupported consumer coverage (publications and CDC).
type SchemaEvolutionTarget struct {
	AccountID  uint32
	DatabaseID uint64
	Database   string
	Table      string
	LogicalID  uint64
	PhysicalID uint64
}

// SchemaEvolutionDeferredView identifies a view created during a multi-step
// restore/clone transaction whose schema-evolution invariant check is deferred
// until after all R/D/T locks and publication replays complete.
type SchemaEvolutionDeferredView struct {
	AccountID  uint32
	DatabaseID uint64
	Database   string
	View       string
}

// SchemaEvolutionDeferredBatch collects schema-evolved destination tables and
// created views across a multi-table DDL transaction (such as CREATE DATABASE
// ... CLONE, RESTORE DATABASE/ACCOUNT/CLUSTER, or PITR restore) so that A +
// TN logtail read barrier + coverage verification executes strictly after all
// R/D/T locks, preserving Lock Order I2 with zero backward locks.
type SchemaEvolutionDeferredBatch struct {
	mu               sync.Mutex
	tables           []SchemaEvolutionTarget
	views            []SchemaEvolutionDeferredView
	createdDatabases map[uint64]struct{}
}

type schemaEvolutionDeferredBatchKey struct{}

// WithSchemaEvolutionDeferredBatch attaches a fresh deferred verification batch
// to ctx so nested TableClone and CreateView scopes defer admission checks
// until the enclosing transaction finishes all R/D/T locking.
func WithSchemaEvolutionDeferredBatch(ctx context.Context) (context.Context, *SchemaEvolutionDeferredBatch) {
	batch := &SchemaEvolutionDeferredBatch{}
	return context.WithValue(ctx, schemaEvolutionDeferredBatchKey{}, batch), batch
}

// SchemaEvolutionDeferredBatchFromContext returns the active deferred batch, or
// nil when running outside a multi-table clone/restore transaction.
func SchemaEvolutionDeferredBatchFromContext(ctx context.Context) *SchemaEvolutionDeferredBatch {
	if ctx == nil {
		return nil
	}
	batch, _ := ctx.Value(schemaEvolutionDeferredBatchKey{}).(*SchemaEvolutionDeferredBatch)
	return batch
}

// RecordCreatedDatabase records a database created by this transaction under D-X.
// Its catalog contents cannot be changed by another transaction before commit.
func (b *SchemaEvolutionDeferredBatch) RecordCreatedDatabase(dbID uint64) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.createdDatabases == nil {
		b.createdDatabases = make(map[uint64]struct{})
	}
	b.createdDatabases[dbID] = struct{}{}
}

// DatabaseEvolution reports whether the batch can determine the database's
// evolved-table status without a catalog scan. A newly created database has
// no pre-existing tables; every evolved clone is recorded in the batch.
func (b *SchemaEvolutionDeferredBatch) DatabaseEvolution(dbID uint64) (table string, known bool) {
	b.mu.Lock()
	defer b.mu.Unlock()
	for _, target := range b.tables {
		if target.DatabaseID == dbID {
			return target.Table, true
		}
	}
	_, known = b.createdDatabases[dbID]
	return "", known
}

// CreatedDatabase reports whether this transaction owns the new database's
// complete contents, including its absence of any pre-existing evolved table.
func (b *SchemaEvolutionDeferredBatch) CreatedDatabase(dbID uint64) bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	_, ok := b.createdDatabases[dbID]
	return ok
}

// SchemaEvolutionMemberLockNames includes the exact catalog key and its
// folded alias. Sessions with different identifier case modes must serialize
// when either mode considers the names equal. Acquire the keys in sorted order.
func SchemaEvolutionMemberLockNames(names []string) []string {
	keys := make([]string, 0, len(names)*2)
	for _, name := range names {
		keys = append(keys, name, tree.NewCStr(name, 2).Compare())
	}
	slices.Sort(keys)
	return slices.Compact(keys)
}

func (b *SchemaEvolutionDeferredBatch) AddTable(target SchemaEvolutionTarget) {
	if b == nil {
		return
	}
	b.mu.Lock()
	b.tables = append(b.tables, target)
	b.mu.Unlock()
}

func (b *SchemaEvolutionDeferredBatch) AddView(view SchemaEvolutionDeferredView) {
	if b == nil {
		return
	}
	b.mu.Lock()
	b.views = append(b.views, view)
	b.mu.Unlock()
}

func (b *SchemaEvolutionDeferredBatch) HasChecks() bool {
	if b == nil {
		return false
	}
	b.mu.Lock()
	has := len(b.tables) > 0 || len(b.views) > 0
	b.mu.Unlock()
	return has
}

func (b *SchemaEvolutionDeferredBatch) HasEvolvedTables() bool {
	if b == nil {
		return false
	}
	b.mu.Lock()
	has := len(b.tables) > 0
	b.mu.Unlock()
	return has
}

func (b *SchemaEvolutionDeferredBatch) Tables() []SchemaEvolutionTarget {
	if b == nil {
		return nil
	}
	b.mu.Lock()
	out := slices.Clone(b.tables)
	b.mu.Unlock()
	return out
}

func (b *SchemaEvolutionDeferredBatch) Views() []SchemaEvolutionDeferredView {
	if b == nil {
		return nil
	}
	b.mu.Lock()
	out := slices.Clone(b.views)
	b.mu.Unlock()
	return out
}

// SchemaEvolutionPubRow is one relevant row read from mo_catalog.mo_pubs.
type SchemaEvolutionPubRow struct {
	PubName         string
	DatabaseName    string
	TableList       string
	ScopeKind       uint8
	QueryDefinition string
}

// SchemaEvolutionTableRow is one ordinary table row read from mo_catalog.mo_tables.
type SchemaEvolutionTableRow struct {
	TableName string
	ExtraInfo []byte
}

// SchemaEvolutionCDCRow is one task row read from mo_catalog.mo_cdc_task.
type SchemaEvolutionCDCRow struct {
	TaskName string
	Tables   string
	Filters  string
}

// PublicationCatalogLayout describes a *known* mo_pubs schema. Zero is
// deliberately not the layout of a legacy catalog.
type PublicationCatalogLayout uint8

const (
	PublicationCatalogLegacy PublicationCatalogLayout = iota + 1
	PublicationCatalogScope
	PublicationCatalogQuery
)

// ResolvePublicationCatalogLayout also handles the frontend's pre-transaction
// compatibility probe, which reads the two columns through mo_columns.
func ResolvePublicationCatalogLayout(ctx context.Context, scope, definition bool) (PublicationCatalogLayout, error) {
	switch {
	case definition && !scope:
		return 0, moerr.NewInternalError(ctx, "mo_pubs.query_definition requires scope_kind")
	case definition:
		return PublicationCatalogQuery, nil
	case scope:
		return PublicationCatalogScope, nil
	default:
		return PublicationCatalogLegacy, nil
	}
}

// ReadPublicationCatalogLayout uses the caller's transaction, including a
// historical snapshot selected by publication replay.
func ReadPublicationCatalogLayout(ctx context.Context, eng engine.Engine, op client.TxnOperator) (PublicationCatalogLayout, error) {
	sysCtx := defines.AttachAccountId(ctx, catalog.System_Account)
	db, err := eng.Database(sysCtx, catalog.MO_CATALOG, op)
	if err != nil {
		return 0, err
	}
	rel, err := db.Relation(sysCtx, catalog.MO_PUBS, nil)
	if err != nil {
		return 0, err
	}
	cols := rel.GetTableDef(sysCtx).GetCols()
	if len(cols) == 0 {
		return 0, moerr.NewInternalError(ctx, "missing mo_pubs table definition")
	}
	return ResolvePublicationCatalogLayout(ctx,
		plan2.FindColumn(cols, "scope_kind") != nil,
		plan2.FindColumn(cols, "query_definition") != nil,
	)
}

// SchemaEvolutionCatalogReader abstracts the non-locking catalog reads executed
// inside the caller's transaction so both compile and frontend share one exact
// Invariant I1 implementation.
type SchemaEvolutionCatalogReader interface {
	QueryMoPubsColumns(ctx context.Context) (PublicationCatalogLayout, error)
	QueryMoPubs(ctx context.Context, sql string) ([]SchemaEvolutionPubRow, error)
	QueryMoTablesViews(ctx context.Context, sql string) ([]string, error)
	QueryMoTablesOrdinary(ctx context.Context, sql string) ([]SchemaEvolutionTableRow, error)
	QueryMoCDCTasks(ctx context.Context, sql string) ([]SchemaEvolutionCDCRow, error)
}

// The admission mode is retained through transaction close, including a
// statement rollback. Reject a mode change before attempting the row lock:
// a second shared request must never scan under a previously held A-X, and
// a second exclusive request must never upgrade A-S.
var schemaEvolutionAdmissionModes sync.Map

func checkSchemaEvolutionAdmissionMode(ctx context.Context, op client.TxnOperator, mode lock.LockMode) error {
	if op == nil || len(op.Txn().ID) == 0 {
		return nil
	}
	id := string(op.Txn().ID)
	if previous, loaded := schemaEvolutionAdmissionModes.Load(id); loaded && previous != mode {
		return moerr.NewNotSupported(ctx, "schema evolution admission cannot change lock mode within a transaction")
	}
	return nil
}

func recordSchemaEvolutionAdmissionMode(ctx context.Context, op client.TxnOperator, mode lock.LockMode) error {
	if op == nil || len(op.Txn().ID) == 0 {
		return nil
	}
	id := string(op.Txn().ID)
	previous, loaded := schemaEvolutionAdmissionModes.LoadOrStore(id, mode)
	if loaded {
		if previous != mode {
			return moerr.NewNotSupported(ctx, "schema evolution admission cannot change lock mode within a transaction")
		}
		return nil
	}
	op.AppendEventCallback(client.ClosedEvent, client.NewTxnEventCallback(func(context.Context, client.TxnOperator, client.TxnEvent, any) error {
		schemaEvolutionAdmissionModes.Delete(id)
		return nil
	}))
	return nil
}

// LockSchemaEvolutionAdmission locks the global schema-evolution admission row
// (mo_catalog.mo_tables row for mo_catalog.mo_pubs, lock group 0) in mode and
// advances the RC transaction snapshot to the TN logtail read barrier.
//
// Lock Order I2: callers MUST acquire all R / D / sorted T / physical-table
// locks before calling this function and MUST NOT acquire any R / D / T /
// physical-table lock after calling it.
func LockSchemaEvolutionAdmission(
	ctx context.Context,
	eng engine.Engine,
	proc *process.Process,
	mode lock.LockMode,
) error {
	if proc == nil || eng == nil {
		return moerr.NewInternalError(ctx, "schema evolution admission requires an engine process")
	}
	txnOp := proc.GetTxnOperator()
	if txnOp == nil || !txnOp.Txn().IsPessimistic() || !txnOp.Txn().IsRCIsolation() {
		return moerr.NewNotSupported(ctx, "schema evolution admission requires a pessimistic read-committed transaction")
	}
	if mode != lock.LockMode_Shared && mode != lock.LockMode_Exclusive {
		return moerr.NewInternalErrorf(ctx, "unsupported schema evolution admission lock mode %v", mode)
	}
	if err := checkSchemaEvolutionAdmissionMode(ctx, txnOp, mode); err != nil {
		return err
	}
	sysCtx := defines.AttachAccountId(ctx, catalog.System_Account)
	db, err := eng.Database(sysCtx, catalog.MO_CATALOG, txnOp)
	if err != nil {
		return err
	}
	rel, err := db.Relation(sysCtx, catalog.MO_TABLES, nil)
	if err != nil {
		return err
	}
	keys, err := getLockBatch(proc, catalog.System_Account, []string{catalog.MO_CATALOG, catalog.MO_PUBS})
	if err != nil {
		return err
	}
	defer keys.Vecs[0].Free(proc.Mp())

	switch mode {
	case lock.LockMode_Shared:
		err = lockop.LockSharedRowsForSnapshotRefresh(
			eng, proc, rel, rel.GetTableID(sysCtx), keys, 0, *keys.Vecs[0].GetType(), catalog.System_Account,
		)
	case lock.LockMode_Exclusive:
		err = lockop.LockRowsForSnapshotRefresh(
			eng, proc, rel, rel.GetTableID(sysCtx), keys, 0, *keys.Vecs[0].GetType(),
			lock.LockMode_Exclusive, lock.Sharding_None, catalog.System_Account,
		)
	default:
		return moerr.NewInternalErrorf(ctx, "unsupported schema evolution admission lock mode %v", mode)
	}
	if err != nil {
		return err
	}
	if err := recordSchemaEvolutionAdmissionMode(ctx, txnOp, mode); err != nil {
		return err
	}

	return advanceSchemaEvolutionSnapshot(ctx, eng, txnOp)
}

func advanceSchemaEvolutionSnapshot(ctx context.Context, eng engine.Engine, txnOp client.TxnOperator) error {
	barrier, ok := getLogtailReadBarrier(eng)
	if !ok {
		return moerr.NewInternalError(ctx, "schema evolution logtail read barrier is unavailable")
	}
	frontier, err := barrier.AcquireLogtailReadBarrier(ctx)
	if err != nil {
		return err
	}
	ws := txnOp.GetWorkspace()
	if ws == nil {
		return moerr.NewInternalError(ctx, "missing transaction workspace for schema evolution admission")
	}
	return ws.AdvanceSnapshot(ctx, frontier)
}

var lockSchemaEvolutionAdmission = LockSchemaEvolutionAdmission

// SplitPublicationMemberList splits a persisted mo_pubs.table_list value while
// preserving exact member bytes (leading/trailing spaces in quoted identifiers).
func SplitPublicationMemberList(tables string) []string {
	if tables == "" {
		return nil
	}
	names := make([]string, 0, 4)
	for _, name := range strings.Split(tables, pubsub.Sep) {
		if name != "" {
			names = append(names, name)
		}
	}
	return names
}

// SchemaEvolutionNameMatches compares two catalog relation names under
// lowerCaseTableNames using MatrixOne's identifier comparison policy.
func SchemaEvolutionNameMatches(a, b string, lowerCaseTableNames int64) bool {
	if lowerCaseTableNames == 0 {
		return a == b
	}
	return tree.NewCStr(a, lowerCaseTableNames).Compare() == tree.NewCStr(b, lowerCaseTableNames).Compare()
}

// BuildListedViewsPointQuerySQL builds the O(|listed members|) point query on
// mo_catalog.mo_tables to detect whether any explicitly listed publication
// member in dbID is a view (relkind = 'v'). Never scans ordinary tables and
// never parses view SQL.
func BuildListedViewsPointQuerySQL(dbID uint64, members []string, lowerCaseTableNames int64) string {
	if lowerCaseTableNames == 2 {
		needsSuperset := false
		lowerQuoted := make([]string, 0, len(members))
		for _, member := range members {
			if !utf8.ValidString(member) {
				needsSuperset = true
				break
			}
			lowerQuoted = append(lowerQuoted, sqlquote.String(tree.NewCStr(member, 2).Compare()))
		}
		if needsSuperset {
			return fmt.Sprintf(
				"select relname from mo_catalog.mo_tables where reldatabase_id = %d and relkind = '%s'",
				dbID, catalog.SystemViewRel,
			)
		}
		return fmt.Sprintf(
			"select relname from mo_catalog.mo_tables where reldatabase_id = %d and relkind = '%s' and lower(relname) in (%s)",
			dbID, catalog.SystemViewRel, strings.Join(lowerQuoted, ","),
		)
	}
	quoted := make([]string, 0, len(members))
	for _, member := range members {
		quoted = append(quoted, sqlquote.String(member))
	}
	return fmt.Sprintf(
		"select relname from mo_catalog.mo_tables where reldatabase_id = %d and relkind = '%s' and relname in (%s)",
		dbID, catalog.SystemViewRel, strings.Join(quoted, ","),
	)
}

func checkedPublicationLayout(ctx context.Context, reader SchemaEvolutionCatalogReader) (PublicationCatalogLayout, error) {
	layout, err := reader.QueryMoPubsColumns(ctx)
	if err == nil && (layout < PublicationCatalogLegacy || layout > PublicationCatalogQuery) {
		return 0, moerr.NewInternalError(ctx, "unknown mo_pubs layout")
	}
	return layout, err
}

func buildMoPubsCoverageSQL(layout PublicationCatalogLayout, accountID uint32, dbID uint64) string {
	scopeExpr := "0"
	if layout != PublicationCatalogLegacy {
		scopeExpr = "scope_kind"
	}
	queryDefExpr := "''"
	if layout == PublicationCatalogQuery {
		queryDefExpr = "coalesce(query_definition, '')"
	}
	return fmt.Sprintf(
		"select pub_name, database_name, coalesce(table_list, ''), %s, %s from mo_catalog.mo_pubs "+
			"where database_id = %d or (account_id = %d and database_name = '*')",
		scopeExpr, queryDefExpr, dbID, accountID,
	)
}

func buildMoPubsDatabaseExplicitSQL(layout PublicationCatalogLayout, dbID uint64) string {
	if layout != PublicationCatalogLegacy {
		return fmt.Sprintf(
			"select pub_name, database_name, coalesce(table_list, ''), scope_kind, '' from mo_catalog.mo_pubs "+
				"where database_id = %d and scope_kind = %d and table_list <> '*' and table_list <> ''",
			dbID, pubsub.PublicationScopeTables,
		)
	}
	return fmt.Sprintf(
		"select pub_name, database_name, coalesce(table_list, ''), 0, '' from mo_catalog.mo_pubs "+
			"where database_id = %d and table_list <> '*' and table_list <> ''",
		dbID,
	)
}

// sourceCoverage is scratch space for one ordered, read-only post-barrier
// pass. Retain at most one database and one account. Returning to a previous
// group reads it again rather than retaining every catalog in a large restore.
type sourceCoverage struct {
	op         client.TxnOperator
	snapshot   timestamp.Timestamp
	layout     PublicationCatalogLayout
	accountID  uint32
	databaseID uint64
	pubs       []SchemaEvolutionPubRow
	defs       map[int]queryCoverage
	cdcRead    bool
	tasks      []SchemaEvolutionCDCRow
	patterns   []cdc.PatternTuples
}

// CheckDeferredSchemaEvolutionTables checks targets in their original order
// after the caller has acquired A-X and advanced the transaction snapshot.
// No state is attached to the transaction or to the deferred batch.
func CheckDeferredSchemaEvolutionTables(
	ctx context.Context,
	reader SchemaEvolutionCatalogReader,
	op client.TxnOperator,
	targets []SchemaEvolutionTarget,
	lowerCaseTableNames int64,
) error {
	var rows sourceCoverage
	if len(targets) == 1 {
		op = nil // No need to retain decoded definitions or check snapshots.
	}
	for _, target := range targets {
		if err := context.Cause(ctx); err != nil {
			return err
		}
		if op == nil {
			rows = sourceCoverage{}
		} else if current := op.SnapshotTS(); rows.op == nil || !current.Equal(rows.snapshot) {
			rows = sourceCoverage{op: op, snapshot: current}
		}
		covered, reason, err := rows.check(ctx, reader, target, lowerCaseTableNames)
		if err != nil {
			return err
		}
		if covered {
			return moerr.NewNotSupportedf(ctx,
				"cannot restore or clone schema-evolved table into %s.%s: %s",
				target.Database, target.Table, reason)
		}
	}
	return nil
}

// CheckSchemaEvolutionSourceCovered is the authoritative post-A + post-barrier
// writer-side coverage checker enforcing Invariant I1:
//
//  1. Relevant mo_pubs rows (database_id = target.DatabaseID OR account_id = target.AccountID AND database_name = '*'):
//     - DATABASE * or ALL TABLES ('*') -> covered.
//     - QUERY PUBLICATION -> covered if non-unavailable and matching LogicalID/PhysicalID/Name,
//     or conservatively covered when query_definition cannot be decoded.
//     - Explicit table_list -> covered if target.Table is listed, OR (symmetric
//     database-level view guard, O(|listed members|), zero full-DB scan and
//     zero view SQL parsing) if any listed member in target.DatabaseID has
//     relkind = 'v'.
//  2. Relevant mo_cdc_task rows (account_id = target.AccountID):
//     - Covered if patterns.CoversSource(target.Database, target.Table, filters) is true.
func CheckSchemaEvolutionSourceCovered(
	ctx context.Context,
	reader SchemaEvolutionCatalogReader,
	target SchemaEvolutionTarget,
	lowerCaseTableNames int64,
) (bool, string, error) {
	var rows sourceCoverage
	return rows.check(ctx, reader, target, lowerCaseTableNames)
}

func (rows *sourceCoverage) check(
	ctx context.Context,
	reader SchemaEvolutionCatalogReader,
	target SchemaEvolutionTarget,
	lowerCaseTableNames int64,
) (bool, string, error) {
	if target.DatabaseID == 0 {
		return false, "", moerr.NewInternalErrorf(ctx, "schema evolution coverage check requires non-zero database id for %s.%s", target.Database, target.Table)
	}

	if rows.layout == 0 {
		layout, err := checkedPublicationLayout(ctx, reader)
		if err != nil {
			return false, "", err
		}
		rows.layout = layout
	}
	if rows.accountID != target.AccountID {
		*rows = sourceCoverage{op: rows.op, snapshot: rows.snapshot, layout: rows.layout, accountID: target.AccountID}
	}
	newDatabase := rows.databaseID != target.DatabaseID
	if newDatabase {
		pubs, err := reader.QueryMoPubs(ctx, buildMoPubsCoverageSQL(rows.layout, target.AccountID, target.DatabaseID))
		if err != nil {
			return false, "", err
		}
		rows.databaseID, rows.pubs, rows.defs = target.DatabaseID, pubs, nil
	}

	if covered, reason, err := rows.checkPublications(ctx, reader, target, lowerCaseTableNames, newDatabase); covered || err != nil {
		return covered, reason, err
	}
	// A read for another database may have advanced the snapshot during
	// this target. Do not reuse tasks from the previous database in that case.
	if newDatabase && rows.cdcRead && !rows.op.SnapshotTS().Equal(rows.snapshot) {
		rows.tasks, rows.patterns, rows.cdcRead = nil, nil, false
	}
	return rows.checkCDC(ctx, reader, target)
}

// queryCoverage holds only the identity needed by admission. In particular,
// a batch does not retain decoded SQL, result columns or restore metadata.
type queryCoverage struct {
	mode    int64
	sources []pubsub.QueryPublicationSource
}

func (rows *sourceCoverage) querySources(i int) (queryCoverage, error) {
	if cached, ok := rows.defs[i]; ok {
		return cached, nil
	}
	def, err := pubsub.DecodeQueryPublication(rows.pubs[i].QueryDefinition)
	if err != nil {
		return queryCoverage{}, err
	}
	entry := queryCoverage{mode: def.LowerCaseTableNames}
	if !def.Unavailable {
		entry.sources = def.Sources
	}
	if rows.op != nil {
		// DecodeQueryPublication gave us an owned slice.
		for i := range entry.sources {
			entry.sources[i].Columns = nil
			entry.sources[i].RestoreOrigin = nil
		}
		if rows.defs == nil {
			rows.defs = make(map[int]queryCoverage)
		}
		rows.defs[i] = entry
	}
	return entry, nil
}

func (rows *sourceCoverage) checkPublications(
	ctx context.Context,
	reader SchemaEvolutionCatalogReader,
	target SchemaEvolutionTarget,
	lowerCaseTableNames int64,
	newDatabase bool,
) (bool, string, error) {
	// Collect unique explicit members for the O(|listed members|) view point check.
	explicitMembers := make([]string, 0)
	memberPub := make(map[string]string)

	for i, pub := range rows.pubs {
		if pub.DatabaseName == pubsub.TableAll {
			return true, fmt.Sprintf("publication '%s' covers all databases", pub.PubName), nil
		}
		isQueryPub := pub.ScopeKind == pubsub.PublicationScopeQuery || (pub.TableList == "" && pub.QueryDefinition != "")
		if isQueryPub {
			query, err := rows.querySources(i)
			if err != nil {
				return true, fmt.Sprintf("query publication '%s' definition cannot be decoded", pub.PubName), nil
			}
			for _, source := range query.sources {
				if (target.LogicalID != 0 && source.LogicalID == target.LogicalID) ||
					(target.PhysicalID != 0 && source.PhysicalID == target.PhysicalID) ||
					SchemaEvolutionNameMatches(source.Name, target.Table, query.mode) {
					return true, fmt.Sprintf("query publication '%s' covers table %s.%s", pub.PubName, target.Database, target.Table), nil
				}
			}
			continue
		}
		if pub.ScopeKind != pubsub.PublicationScopeTables {
			return true, fmt.Sprintf("publication '%s' has unsupported scope kind %d", pub.PubName, pub.ScopeKind), nil
		}
		if pub.TableList == pubsub.TableAll {
			return true, fmt.Sprintf("publication '%s' covers all tables in database '%s'", pub.PubName, target.Database), nil
		}
		for _, member := range SplitPublicationMemberList(pub.TableList) {
			if SchemaEvolutionNameMatches(member, target.Table, lowerCaseTableNames) {
				return true, fmt.Sprintf("publication '%s' lists table %s.%s", pub.PubName, target.Database, target.Table), nil
			}
			// Only the first target that passes direct membership needs
			// the point query. The list and comparison mode are unchanged
			// for subsequent targets in this database and snapshot.
			if !newDatabase {
				continue
			}
			key := member
			if lowerCaseTableNames != 0 {
				key = tree.NewCStr(member, lowerCaseTableNames).Compare()
			}
			if _, ok := memberPub[key]; !ok {
				explicitMembers = append(explicitMembers, member)
				memberPub[key] = pub.PubName
			}
		}
	}

	if len(explicitMembers) > 0 {
		viewSQL := BuildListedViewsPointQuerySQL(target.DatabaseID, explicitMembers, lowerCaseTableNames)
		views, err := reader.QueryMoTablesViews(ctx, viewSQL)
		if err != nil {
			return false, "", err
		}
		for _, viewName := range views {
			key := viewName
			if lowerCaseTableNames != 0 {
				key = tree.NewCStr(viewName, lowerCaseTableNames).Compare()
			}
			if pubName, ok := memberPub[key]; ok {
				return true, fmt.Sprintf("publication '%s' publishes view %s.%s", pubName, target.Database, viewName), nil
			}
		}
	}

	return false, "", nil
}

func (rows *sourceCoverage) checkCDC(
	ctx context.Context,
	reader SchemaEvolutionCatalogReader,
	target SchemaEvolutionTarget,
) (bool, string, error) {
	// Preserve first failure: neither fetch nor decode tasks before the
	// publication and listed-view checks have passed for this target.
	if !rows.cdcRead {
		sql := fmt.Sprintf(
			"select task_name, tables, coalesce(filters, '') from mo_catalog.mo_cdc_task where account_id = %d",
			target.AccountID,
		)
		tasks, err := reader.QueryMoCDCTasks(ctx, sql)
		if err != nil {
			return false, "", err
		}
		rows.tasks, rows.cdcRead = tasks, true
	}
	for i, row := range rows.tasks {
		var pts cdc.PatternTuples
		if i < len(rows.patterns) {
			pts = rows.patterns[i]
		} else {
			if err := cdc.JsonDecode(row.Tables, &pts); err != nil {
				return false, "", moerr.NewInternalErrorf(ctx, "failed to decode CDC task '%s' source patterns: %v", row.TaskName, err)
			}
			if rows.op != nil {
				rows.patterns = append(rows.patterns, pts)
			}
		}
		covered, err := pts.CoversSource(target.Database, target.Table, row.Filters)
		if err != nil {
			return false, "", moerr.NewInternalErrorf(ctx, "failed to evaluate CDC task '%s' exclude filter: %v", row.TaskName, err)
		}
		if covered {
			return true, fmt.Sprintf("CDC task '%s' covers table %s.%s", row.TaskName, target.Database, target.Table), nil
		}
	}

	return false, "", nil
}

func explicitPubListsMember(
	ctx context.Context,
	reader SchemaEvolutionCatalogReader,
	dbID uint64,
	memberName string,
	lowerCaseTableNames int64,
) (bool, string, error) {
	layout, err := checkedPublicationLayout(ctx, reader)
	if err != nil {
		return false, "", err
	}
	pubs, err := reader.QueryMoPubs(ctx, buildMoPubsDatabaseExplicitSQL(layout, dbID))
	if err != nil {
		return false, "", err
	}
	for _, pub := range pubs {
		for _, member := range SplitPublicationMemberList(pub.TableList) {
			if SchemaEvolutionNameMatches(member, memberName, lowerCaseTableNames) {
				return true, pub.PubName, nil
			}
		}
	}
	return false, "", nil
}

func databaseHasSchemaEvolvedTable(
	ctx context.Context,
	reader SchemaEvolutionCatalogReader,
	dbID uint64,
) (bool, string, error) {
	sql := fmt.Sprintf(
		"select relname, extra_info from mo_catalog.mo_tables where reldatabase_id = %d and relkind = '%s'",
		dbID, catalog.SystemOrdinaryRel,
	)
	rows, err := reader.QueryMoTablesOrdinary(ctx, sql)
	if err != nil {
		return false, "", err
	}
	for _, row := range rows {
		evolved, err := catalog.ExtraInfoHasSchemaEvolved(row.ExtraInfo)
		if err != nil {
			return false, "", err
		}
		if evolved {
			return true, row.TableName, nil
		}
	}
	return false, "", nil
}

// CheckCreateViewSchemaEvolution runs under the view's exclusive member lock.
// A-S excludes evolved-table writers; the member lock excludes publication
// writers listing the same name. Read both predicates after the TN barrier.
func CheckCreateViewSchemaEvolution(
	ctx context.Context,
	reader SchemaEvolutionCatalogReader,
	lockAndBarrier func() error,
	dbID uint64,
	dbName, viewName string,
	lowerCaseTableNames int64,
) error {
	if dbID == 0 {
		return moerr.NewInternalErrorf(ctx, "create view schema evolution guard requires non-zero database id for %s.%s", dbName, viewName)
	}
	if err := lockAndBarrier(); err != nil {
		return err
	}
	return CheckDeferredViewSchemaEvolutionPostBarrier(
		ctx, reader,
		SchemaEvolutionDeferredView{DatabaseID: dbID, Database: dbName, View: viewName},
		lowerCaseTableNames, nil,
	)
}

// CheckDeferredViewSchemaEvolutionPostBarrier verifies a created view against
// Invariant I1 when A and the TN logtail read barrier are already held.
func CheckDeferredViewSchemaEvolutionPostBarrier(
	ctx context.Context,
	reader SchemaEvolutionCatalogReader,
	view SchemaEvolutionDeferredView,
	lowerCaseTableNames int64,
	batch *SchemaEvolutionDeferredBatch,
) error {
	if view.DatabaseID == 0 {
		return moerr.NewInternalErrorf(ctx, "view schema evolution guard requires non-zero database id for %s.%s", view.Database, view.View)
	}
	listed, pubName, err := explicitPubListsMember(ctx, reader, view.DatabaseID, view.View, lowerCaseTableNames)
	if err != nil || !listed {
		return err
	}
	var evolvedTbl string
	if batch != nil && batch.HasEvolvedTables() {
		var known bool
		evolvedTbl, known = batch.DatabaseEvolution(view.DatabaseID)
		if !known {
			return moerr.NewInternalErrorf(ctx, "cannot determine evolved-table coverage of existing database %s during mixed restore", view.Database)
		}
	} else {
		var evolved bool
		evolved, evolvedTbl, err = databaseHasSchemaEvolvedTable(ctx, reader, view.DatabaseID)
		if err != nil || !evolved {
			return err
		}
	}
	if evolvedTbl == "" {
		return nil
	}
	return moerr.NewNotSupportedf(
		ctx,
		"cannot create view %s.%s listed by publication '%s' while database contains schema-evolved table %s.%s",
		view.Database, view.View, pubName, view.Database, evolvedTbl,
	)
}

type compileSchemaEvolutionCatalogReader struct {
	c *Compile
}

func (r compileSchemaEvolutionCatalogReader) QueryMoPubsColumns(ctx context.Context) (PublicationCatalogLayout, error) {
	return ReadPublicationCatalogLayout(ctx, r.c.e, r.c.proc.GetTxnOperator())
}

func (r compileSchemaEvolutionCatalogReader) QueryMoPubs(ctx context.Context, sql string) ([]SchemaEvolutionPubRow, error) {
	res, err := r.c.runSqlWithResultAndOptions(sql, int32(catalog.System_Account), executor.StatementOption{}.WithDisableLog())
	if err != nil {
		return nil, err
	}
	defer res.Close()
	var rows []SchemaEvolutionPubRow
	var readErr error
	res.ReadRows(func(count int, cols []*vector.Vector) bool {
		for i := 0; i < count; i++ {
			scopeKind, err := readUint8VectorValue(ctx, cols[3], i)
			if err != nil {
				readErr = err
				return false
			}
			var queryDef string
			if !cols[4].IsNull(uint64(i)) {
				queryDef = cols[4].GetStringAt(i)
			}
			rows = append(rows, SchemaEvolutionPubRow{
				PubName:         cols[0].GetStringAt(i),
				DatabaseName:    cols[1].GetStringAt(i),
				TableList:       cols[2].GetStringAt(i),
				ScopeKind:       scopeKind,
				QueryDefinition: queryDef,
			})
		}
		return true
	})
	return rows, readErr
}

func (r compileSchemaEvolutionCatalogReader) QueryMoTablesViews(ctx context.Context, sql string) ([]string, error) {
	res, err := r.c.runSqlWithResultAndOptions(sql, int32(catalog.System_Account), executor.StatementOption{}.WithDisableLog())
	if err != nil {
		return nil, err
	}
	defer res.Close()
	var views []string
	res.ReadRows(func(count int, cols []*vector.Vector) bool {
		for i := 0; i < count; i++ {
			views = append(views, cols[0].GetStringAt(i))
		}
		return true
	})
	return views, nil
}

func (r compileSchemaEvolutionCatalogReader) QueryMoTablesOrdinary(ctx context.Context, sql string) ([]SchemaEvolutionTableRow, error) {
	res, err := r.c.runSqlWithResultAndOptions(sql, int32(catalog.System_Account), executor.StatementOption{}.WithDisableLog())
	if err != nil {
		return nil, err
	}
	defer res.Close()
	var rows []SchemaEvolutionTableRow
	res.ReadRows(func(count int, cols []*vector.Vector) bool {
		for i := 0; i < count; i++ {
			var extra []byte
			if !cols[1].IsNull(uint64(i)) {
				extra = slices.Clone(cols[1].GetBytesAt(i))
			}
			rows = append(rows, SchemaEvolutionTableRow{
				TableName: cols[0].GetStringAt(i),
				ExtraInfo: extra,
			})
		}
		return true
	})
	return rows, nil
}

func (r compileSchemaEvolutionCatalogReader) QueryMoCDCTasks(ctx context.Context, sql string) ([]SchemaEvolutionCDCRow, error) {
	res, err := r.c.runSqlWithResultAndOptions(sql, int32(catalog.System_Account), executor.StatementOption{}.WithDisableLog())
	if err != nil {
		return nil, err
	}
	defer res.Close()
	var rows []SchemaEvolutionCDCRow
	res.ReadRows(func(count int, cols []*vector.Vector) bool {
		for i := 0; i < count; i++ {
			var filters string
			if !cols[2].IsNull(uint64(i)) {
				filters = cols[2].GetStringAt(i)
			}
			rows = append(rows, SchemaEvolutionCDCRow{
				TaskName: cols[0].GetStringAt(i),
				Tables:   cols[1].GetStringAt(i),
				Filters:  filters,
			})
		}
		return true
	})
	return rows, nil
}

func readUint8VectorValue(ctx context.Context, vec *vector.Vector, row int) (uint8, error) {
	if vec.IsNull(uint64(row)) {
		return 0, nil
	}
	switch vec.GetType().Oid {
	case types.T_uint8:
		return vector.GetFixedAtNoTypeCheck[uint8](vec, row), nil
	case types.T_uint16:
		return uint8(vector.GetFixedAtNoTypeCheck[uint16](vec, row)), nil
	case types.T_uint32:
		return uint8(vector.GetFixedAtNoTypeCheck[uint32](vec, row)), nil
	case types.T_uint64:
		return uint8(vector.GetFixedAtNoTypeCheck[uint64](vec, row)), nil
	case types.T_int8:
		return uint8(vector.GetFixedAtNoTypeCheck[int8](vec, row)), nil
	case types.T_int16:
		return uint8(vector.GetFixedAtNoTypeCheck[int16](vec, row)), nil
	case types.T_int32:
		return uint8(vector.GetFixedAtNoTypeCheck[int32](vec, row)), nil
	case types.T_int64:
		return uint8(vector.GetFixedAtNoTypeCheck[int64](vec, row)), nil
	default:
		return 0, moerr.NewInternalErrorf(ctx, "unexpected scope_kind column type %s", vec.GetType().Oid.OidString())
	}
}

// SchemaEvolutionSourceCovered checks whether target is covered by any
// unsupported consumer (publication or CDC) in the caller's transaction.
// Callers MUST already hold A and have advanced to the TN logtail read barrier.
func SchemaEvolutionSourceCovered(ctx context.Context, c *Compile, target SchemaEvolutionTarget) (bool, string, error) {
	return CheckSchemaEvolutionSourceCovered(ctx, compileSchemaEvolutionCatalogReader{c: c}, target, c.getLower())
}

// InstantAddSourceCovered is an alias for SchemaEvolutionSourceCovered for
// instant ADD COLUMN admission (#33761).
func InstantAddSourceCovered(ctx context.Context, c *Compile, target SchemaEvolutionTarget) (bool, string, error) {
	return SchemaEvolutionSourceCovered(ctx, c, target)
}

type executorSchemaEvolutionCatalogReader struct {
	eng  engine.Engine
	proc *process.Process
	exec executor.SQLExecutor
}

func (r executorSchemaEvolutionCatalogReader) execOptions() executor.Options {
	return executor.Options{}.
		WithDisableIncrStatement().
		WithTxn(r.proc.GetTxnOperator()).
		WithAccountID(catalog.System_Account)
}

func (r executorSchemaEvolutionCatalogReader) QueryMoPubsColumns(ctx context.Context) (PublicationCatalogLayout, error) {
	return ReadPublicationCatalogLayout(ctx, r.eng, r.proc.GetTxnOperator())
}

func (r executorSchemaEvolutionCatalogReader) QueryMoPubs(ctx context.Context, sql string) ([]SchemaEvolutionPubRow, error) {
	res, err := r.exec.Exec(ctx, sql, r.execOptions())
	if err != nil {
		return nil, err
	}
	defer res.Close()
	var rows []SchemaEvolutionPubRow
	var readErr error
	res.ReadRows(func(count int, cols []*vector.Vector) bool {
		for i := 0; i < count; i++ {
			scopeKind, err := readUint8VectorValue(ctx, cols[3], i)
			if err != nil {
				readErr = err
				return false
			}
			var queryDef string
			if !cols[4].IsNull(uint64(i)) {
				queryDef = cols[4].GetStringAt(i)
			}
			rows = append(rows, SchemaEvolutionPubRow{
				PubName:         cols[0].GetStringAt(i),
				DatabaseName:    cols[1].GetStringAt(i),
				TableList:       cols[2].GetStringAt(i),
				ScopeKind:       scopeKind,
				QueryDefinition: queryDef,
			})
		}
		return true
	})
	return rows, readErr
}

func (r executorSchemaEvolutionCatalogReader) QueryMoTablesViews(ctx context.Context, sql string) ([]string, error) {
	res, err := r.exec.Exec(ctx, sql, r.execOptions())
	if err != nil {
		return nil, err
	}
	defer res.Close()
	var views []string
	res.ReadRows(func(count int, cols []*vector.Vector) bool {
		for i := 0; i < count; i++ {
			views = append(views, cols[0].GetStringAt(i))
		}
		return true
	})
	return views, nil
}

func (r executorSchemaEvolutionCatalogReader) QueryMoTablesOrdinary(ctx context.Context, sql string) ([]SchemaEvolutionTableRow, error) {
	res, err := r.exec.Exec(ctx, sql, r.execOptions())
	if err != nil {
		return nil, err
	}
	defer res.Close()
	var rows []SchemaEvolutionTableRow
	res.ReadRows(func(count int, cols []*vector.Vector) bool {
		for i := 0; i < count; i++ {
			var extra []byte
			if !cols[1].IsNull(uint64(i)) {
				extra = slices.Clone(cols[1].GetBytesAt(i))
			}
			rows = append(rows, SchemaEvolutionTableRow{
				TableName: cols[0].GetStringAt(i),
				ExtraInfo: extra,
			})
		}
		return true
	})
	return rows, nil
}

func (r executorSchemaEvolutionCatalogReader) QueryMoCDCTasks(ctx context.Context, sql string) ([]SchemaEvolutionCDCRow, error) {
	res, err := r.exec.Exec(ctx, sql, r.execOptions())
	if err != nil {
		return nil, err
	}
	defer res.Close()
	var rows []SchemaEvolutionCDCRow
	res.ReadRows(func(count int, cols []*vector.Vector) bool {
		for i := 0; i < count; i++ {
			var filters string
			if !cols[2].IsNull(uint64(i)) {
				filters = cols[2].GetStringAt(i)
			}
			rows = append(rows, SchemaEvolutionCDCRow{
				TaskName: cols[0].GetStringAt(i),
				Tables:   cols[1].GetStringAt(i),
				Filters:  filters,
			})
		}
		return true
	})
	return rows, nil
}

// InstantAddPlanSourceCovered runs the fast-path planner consumer coverage
// check using the shared CheckSchemaEvolutionSourceCovered logic (DATABASE *,
// ALL TABLES, QUERY PUBLICATION, explicit table_list + symmetric view guard,
// and mo_cdc_task exclude patterns). Execution re-verifies authoritatively
// under A-X + TN logtail read barrier.
func InstantAddPlanSourceCovered(
	ctx context.Context,
	eng engine.Engine,
	proc *process.Process,
	account uint32,
	def *plan.TableDef,
	lowerCaseTableNames int64,
) (bool, error) {
	if proc == nil || eng == nil || def == nil {
		return false, moerr.NewInternalError(ctx, "missing engine process for instant ADD COLUMN coverage check")
	}
	value, ok := moruntime.ServiceRuntime(proc.GetService()).GetGlobalVariables(moruntime.InternalSQLExecutor)
	if !ok {
		return false, moerr.NewInternalError(ctx, "missing internal SQL executor for instant ADD COLUMN")
	}
	reader := executorSchemaEvolutionCatalogReader{
		eng:  eng,
		proc: proc,
		exec: value.(executor.SQLExecutor),
	}
	target := SchemaEvolutionTarget{
		AccountID:  account,
		DatabaseID: def.DbId,
		Database:   def.DbName,
		Table:      def.Name,
		LogicalID:  plan2.SnapshotTableID(def),
		PhysicalID: def.TblId,
	}
	covered, _, err := CheckSchemaEvolutionSourceCovered(ctx, reader, target, lowerCaseTableNames)
	return covered, err
}

func isRelationSchemaEvolved(ctx context.Context, rel engine.Relation, planDef *plan.TableDef) bool {
	if rel != nil {
		if extra := rel.GetExtraInfo(); extra != nil && features.IsSchemaEvolved(extra.FeatureFlag) {
			return true
		}
		if def := rel.GetTableDef(ctx); def != nil && features.IsSchemaEvolved(def.FeatureFlag) {
			return true
		}
	}
	return planDef != nil && features.IsSchemaEvolved(planDef.FeatureFlag)
}

func upsertRenamedEvolvedTarget(targets *[]SchemaEvolutionTarget, target SchemaEvolutionTarget) {
	for i := range *targets {
		if target.PhysicalID != 0 && (*targets)[i].PhysicalID == target.PhysicalID {
			(*targets)[i] = target
			return
		}
	}
	*targets = append(*targets, target)
}

func checkRenamedEvolvedTargets(c *Compile, targets []SchemaEvolutionTarget) error {
	if len(targets) == 0 {
		return nil
	}
	ctx := c.proc.Ctx
	if err := lockSchemaEvolutionAdmission(ctx, c.e, c.proc, lock.LockMode_Exclusive); err != nil {
		return err
	}
	for _, target := range targets {
		covered, reason, err := SchemaEvolutionSourceCovered(ctx, c, target)
		if err != nil {
			return err
		}
		if covered {
			return moerr.NewNotSupportedf(
				ctx,
				"cannot rename schema-evolved table to %s.%s: %s",
				target.Database, target.Table, reason,
			)
		}
	}
	return nil
}

func checkClonedEvolvedTable(c *Compile, clonePlan *plan.CloneTable) error {
	if clonePlan == nil {
		return nil
	}
	createTbl := clonePlan.GetCreateTable().GetDdl().GetCreateTable()
	if createTbl != nil && createTbl.GetTemporary() {
		return nil
	}
	dstDB := clonePlan.GetDstDatabaseName()
	dstTbl := clonePlan.GetDstTableName()
	if dstDB == "" || needSkipDbs[dstDB] {
		return nil
	}
	srcEvolved := clonePlan.GetSrcTableDef() != nil && features.IsSchemaEvolved(clonePlan.GetSrcTableDef().GetFeatureFlag())
	dstDefEvolved := createTbl != nil && createTbl.GetTableDef() != nil && features.IsSchemaEvolved(createTbl.GetTableDef().GetFeatureFlag())
	if !srcEvolved && !dstDefEvolved {
		return nil
	}

	ctx := c.proc.Ctx
	accountID, err := defines.GetAccountId(ctx)
	if err != nil {
		return err
	}
	dbSource, err := c.e.Database(ctx, dstDB, c.proc.GetTxnOperator())
	if err != nil {
		return err
	}
	dbID, err := strconv.ParseUint(dbSource.GetDatabaseId(ctx), 10, 64)
	if err != nil {
		return err
	}
	var physicalID, logicalID uint64
	if rel, relErr := dbSource.Relation(ctx, dstTbl, nil); relErr == nil && rel != nil {
		physicalID = rel.GetTableID(ctx)
		if def := rel.GetTableDef(ctx); def != nil {
			logicalID = plan2.SnapshotTableID(def)
		}
	}
	target := SchemaEvolutionTarget{
		AccountID:  accountID,
		DatabaseID: dbID,
		Database:   dstDB,
		Table:      dstTbl,
		LogicalID:  logicalID,
		PhysicalID: physicalID,
	}
	if batch := SchemaEvolutionDeferredBatchFromContext(ctx); batch != nil {
		batch.AddTable(target)
		return nil
	}
	if err := lockSchemaEvolutionAdmission(ctx, c.e, c.proc, lock.LockMode_Exclusive); err != nil {
		return err
	}
	covered, reason, err := SchemaEvolutionSourceCovered(ctx, c, target)
	if err != nil {
		return err
	}
	if covered {
		return moerr.NewNotSupportedf(
			ctx,
			"cannot clone schema-evolved table into %s.%s: %s",
			dstDB, dstTbl, reason,
		)
	}
	return nil
}

func checkCreateViewSchemaEvolution(c *Compile, dbSource engine.Database, dbName, viewName string) error {
	if dbName == "" || needSkipDbs[dbName] {
		return nil
	}
	ctx := c.proc.Ctx
	accountID, err := defines.GetAccountId(ctx)
	if err != nil {
		return err
	}
	dbID, err := strconv.ParseUint(dbSource.GetDatabaseId(ctx), 10, 64)
	if err != nil {
		return err
	}
	if batch := SchemaEvolutionDeferredBatchFromContext(ctx); batch != nil {
		batch.AddView(SchemaEvolutionDeferredView{
			AccountID:  accountID,
			DatabaseID: dbID,
			Database:   dbName,
			View:       viewName,
		})
		return nil
	}
	// T-X on the exact and folded member keys excludes any new explicit
	// publication of this name. Refresh the catalog after T before deciding
	// whether admission is necessary; an unlisted view cannot create I1's
	// forbidden intersection, even if an evolved-table writer commits later.
	txnOp := c.proc.GetTxnOperator()
	if txnOp == nil || !txnOp.Txn().IsPessimistic() || !txnOp.Txn().IsRCIsolation() {
		return moerr.NewNotSupported(ctx, "schema evolution admission requires a pessimistic read-committed transaction")
	}
	reader := compileSchemaEvolutionCatalogReader{c: c}
	if err := advanceSchemaEvolutionSnapshot(ctx, c.e, txnOp); err != nil {
		return err
	}
	listed, _, err := explicitPubListsMember(ctx, reader, dbID, viewName, c.getLower())
	if err != nil || !listed {
		return err
	}
	return CheckCreateViewSchemaEvolution(
		ctx,
		reader,
		func() error {
			return lockSchemaEvolutionAdmission(ctx, c.e, c.proc, lock.LockMode_Shared)
		},
		dbID, dbName, viewName, c.getLower(),
	)
}
