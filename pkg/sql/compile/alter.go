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
	"bytes"
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/gogo/protobuf/proto"
	"github.com/google/uuid"
	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/reuse"
	moruntime "github.com/matrixorigin/matrixone/pkg/common/runtime"
	"github.com/matrixorigin/matrixone/pkg/common/sqlquote"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/defines"
	"github.com/matrixorigin/matrixone/pkg/frontend/databranchutils"
	"github.com/matrixorigin/matrixone/pkg/incrservice"
	indexplugin "github.com/matrixorigin/matrixone/pkg/indexplugin"
	catalogplugin "github.com/matrixorigin/matrixone/pkg/indexplugin/catalog"
	"github.com/matrixorigin/matrixone/pkg/internal/sqlcompat"
	"github.com/matrixorigin/matrixone/pkg/iscp"
	"github.com/matrixorigin/matrixone/pkg/logutil"
	"github.com/matrixorigin/matrixone/pkg/objectio/ioutil"
	"github.com/matrixorigin/matrixone/pkg/pb/api"
	"github.com/matrixorigin/matrixone/pkg/pb/lock"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/lockop"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/table_clone"
	"github.com/matrixorigin/matrixone/pkg/sql/features"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	plan2 "github.com/matrixorigin/matrixone/pkg/sql/plan"
	"github.com/matrixorigin/matrixone/pkg/txn/client"
	"github.com/matrixorigin/matrixone/pkg/util/executor"
	"github.com/matrixorigin/matrixone/pkg/vectorindex/idxcron"
	"github.com/matrixorigin/matrixone/pkg/vm/engine"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/disttae"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
	"go.uber.org/zap"
)

func buildAlterDataBranchLineageSQL(
	oldTableID, newTableID uint64,
	cloneTS int64,
	creator uint32,
	lineageLevel, accountName, databaseName, tableName, snapshotID string,
) (metadataSQL, snapshotSQL string) {
	metadataSQL = fmt.Sprintf(
		"insert into %s.%s values(%d, %d, %d, %d, '%s', false)",
		catalog.MO_CATALOG, catalog.MO_BRANCH_METADATA,
		newTableID, cloneTS, oldTableID, creator, sqlquote.EscapeString(lineageLevel),
	)
	snapshotSQL = fmt.Sprintf(
		`insert into %s.%s(snapshot_id, sname, ts, level, account_name, database_name, table_name, obj_id, kind) `+
			`values ('%s', '%s', %d, 'table', '%s', '%s', '%s', %d, '%s')`,
		catalog.MO_CATALOG, catalog.MO_SNAPSHOTS,
		sqlquote.EscapeString(snapshotID),
		databranchutils.BranchSnapshotName(newTableID),
		cloneTS,
		sqlquote.EscapeString(accountName),
		sqlquote.EscapeString(databaseName),
		sqlquote.EscapeString(tableName),
		oldTableID,
		databranchutils.BranchSnapshotKind,
	)
	return
}

type alterDataBranchLineagePlan struct {
	enabled                  bool
	preserveHistoricalSource bool
	cloneTS                  int64
	fixedCopyTS              bool
	scopedReplacement        bool
	// A live physical edge from the publication probe. Roots and logical
	// branches still require the regular locking read.
	physicalSource *databranchutils.BranchReclaimNode
}

func alterCopySQLAtLineageSnapshot(sql string, plan alterDataBranchLineagePlan) string {
	if !plan.enabled || !plan.fixedCopyTS {
		return sql
	}
	return sql + fmt.Sprintf(" {MO_TS = %d}", plan.cloneTS)
}

func isExplicitAlterTxn(byBegin, autocommit bool) bool {
	return byBegin || !autocommit
}

func shouldUseFixedAlterCopySnapshot(snapshotAdvanced, txnHasWorkspaceHistory bool) bool {
	return snapshotAdvanced && !txnHasWorkspaceHistory
}

func alterDataBranchHistoricalSourceScopeSQL(
	accountName string,
	databaseID, tableID, logicalID uint64,
) string {
	accountName = sqlquote.EscapeString(accountName)
	object := fmt.Sprintf("obj_id = %d", tableID)
	if logicalID != 0 && logicalID != tableID {
		object = fmt.Sprintf("obj_id in (%d,%d)", tableID, logicalID)
	}
	return fmt.Sprintf(
		`(level = 'cluster' or (`+
			`account_name = '%s' and (`+
			`level = 'account' or `+
			`(level = 'database' and obj_id = %d) or `+
			`(level = 'table' and %s)`+
			`)))`,
		accountName, databaseID, object,
	)
}

func alterDataBranchHistoricalSnapshotSourceProbeSQL(
	accountName string,
	databaseID, tableID, logicalID uint64,
	forUpdate bool,
) string {
	lockClause := ""
	if forUpdate {
		lockClause = " for update"
	}
	return databranchutils.HistoricalSnapshotSourceSQL() + " and " +
		alterDataBranchHistoricalSourceScopeSQL(accountName, databaseID, tableID, logicalID) + lockClause
}

// A table snapshot names the table's identity. Broader snapshots own only
// the generations present at their captured catalog timestamps.
func alterCopySnapshotSourceExists(
	query, historicalQuery alterDataBranchQuery,
	sql string,
	tableIDs []uint64,
	logicalID uint64,
) (bool, error) {
	sources, err := readAlterDataBranchSnapshots(query, sql)
	if err != nil {
		return false, err
	}
	if slices.ContainsFunc(sources, func(source databranchutils.HistoricalSource) bool {
		return source.Level == "table"
	}) {
		return true, nil
	}
	lookups := databranchutils.HistoricalSnapshotTableQueries(sources, tableIDs, logicalID)
	slices.Reverse(lookups)
	return alterDataBranchHistoricalSourceExists(historicalQuery, lookups)
}

func alterDataBranchHistoricalPitrSourceProbeSQL(
	accountName string,
	databaseID, tableID, logicalID uint64,
	forUpdate bool,
) string {
	lockClause := ""
	if forUpdate {
		lockClause = " for update"
	}
	return fmt.Sprintf(
		"select 1 from %s.%s where pitr_status = 1 and %s limit 1%s",
		catalog.MO_CATALOG, catalog.MO_PITR,
		alterDataBranchHistoricalSourceScopeSQL(accountName, databaseID, tableID, logicalID),
		lockClause,
	)
}

func alterDataBranchHistoricalSourceExists(
	query alterDataBranchQuery,
	sqls []string,
) (bool, error) {
	for _, sql := range sqls {
		res, err := query(sql)
		if err != nil {
			res.Close()
			return false, err
		}
		hasHistory := false
		res.ReadRows(func(rows int, _ []*vector.Vector) bool {
			hasHistory = rows > 0
			return false
		})
		res.Close()
		if hasHistory {
			return true, nil
		}
	}
	return false, nil
}

// loadTableLineage reads the component containing id. Most tables have
// no lineage or a single COPY edge. Probe both indexed endpoints before
// materializing the catalog for longer chains or branching histories.
func (c *Compile) loadTableLineage(id uint64) (databranchutils.BranchReclaimDag, error) {
	query := func(sql string) (executor.Result, error) {
		return c.runSqlWithResult(sql, int32(catalog.System_Account))
	}
	probe := func(id uint64) (databranchutils.BranchReclaimDag, error) {
		return loadAlterDataBranchDAGRows(query, fmt.Sprintf(" where table_id = %d or p_table_id = %d limit 2", id, id))
	}
	dag, err := probe(id)
	if err != nil || len(dag.Info) == 0 {
		return dag, err
	}
	if node, ok := dag.Info[id]; ok && len(dag.Info) == 1 && node.ParentTableID != 0 {
		parent, err := probe(node.ParentTableID)
		if err != nil {
			return databranchutils.BranchReclaimDag{}, err
		}
		// The parent has neither its own edge nor another child.
		if maps.Equal(parent.Info, dag.Info) {
			return dag, nil
		}
	}
	return c.loadAlterDataBranchDAG(false)
}

func (c *Compile) alterTableHasHistoricalBranchSource(
	oldTableID, logicalID, databaseID uint64,
	forPublication bool,
) (bool, error) {
	accountID, err := defines.GetAccountId(c.proc.Ctx)
	if err != nil {
		return false, err
	}
	account := c.proc.GetSessionInfo().Account
	return alterCopyHistoricalSourceExists(
		func(owner uint32, sql string) (executor.Result, error) { return c.runSqlWithResult(sql, int32(owner)) },
		accountID, account, databaseID, oldTableID, logicalID, forPublication,
	)
}

func alterCopyHistoricalSourceExists(
	query func(uint32, string) (executor.Result, error),
	accountID uint32, accountName string, databaseID, physicalID, logicalID uint64, forUpdate bool,
) (bool, error) {
	snapshotSQL := alterDataBranchHistoricalSnapshotSourceProbeSQL(
		accountName, databaseID, physicalID, logicalID, forUpdate)
	sys := func(sql string) (executor.Result, error) { return query(catalog.System_Account, sql) }
	tableIDs := []uint64{physicalID}
	if logicalID != 0 && logicalID != physicalID {
		tableIDs = append(tableIDs, logicalID)
	}
	covered, err := alterCopySnapshotSourceExists(sys, sys, snapshotSQL, tableIDs, logicalID)
	if err != nil || covered {
		return covered, err
	}
	pitrSQL := alterDataBranchHistoricalPitrSourceProbeSQL(accountName, databaseID, physicalID, logicalID, forUpdate)
	covered, err = alterDataBranchHistoricalSourceExists(sys, []string{pitrSQL})
	if err != nil || covered || accountID == catalog.System_Account {
		return covered, err
	}
	return alterCopySnapshotSourceExists(func(sql string) (executor.Result, error) {
		return query(accountID, sql)
	}, sys, snapshotSQL, tableIDs, logicalID)
}

func (c *Compile) alterTableHasLatestHistoricalBranchSource(
	oldTableID, logicalID, databaseID uint64,
) (hasHistory bool, err error) {
	v, ok := moruntime.ServiceRuntime(c.proc.GetService()).GetGlobalVariables(moruntime.InternalSQLExecutor)
	if !ok {
		return false, moerr.NewInternalErrorNoCtx("missing internal SQL executor")
	}
	exec := v.(executor.SQLExecutor)
	ctx := c.proc.Ctx
	if ctx == nil {
		ctx = c.proc.GetTopContext()
	}
	if ctx == nil {
		ctx = context.Background()
	}
	accountID, err := defines.GetAccountId(ctx)
	if err != nil {
		return false, err
	}
	accountName := c.proc.GetSessionInfo().Account
	err = exec.ExecTxn(ctx, func(txn executor.TxnExecutor) error {
		hasHistory, err = alterCopyHistoricalSourceExists(
			func(owner uint32, sql string) (executor.Result, error) {
				return txn.Exec(sql, executor.StatementOption{}.WithAccountID(owner))
			},
			accountID, accountName, databaseID, oldTableID, logicalID, false,
		)
		return err
	}, executor.Options{}.WithAccountID(catalog.System_Account))
	return hasHistory, err
}

func (c *Compile) lockDataBranchLineageOwnerPublication() error {
	_, err := c.lockLineagePublication(lock.LockMode_Exclusive, false)
	return err
}

// lockLineagePublication fences snapshot and PITR publishers. An exact lock
// lets the owner promote an existing shared hold before the catalog write.
func (c *Compile) lockLineagePublication(mode lock.LockMode, advanceSnapshot bool) (int64, error) {
	var publicationTS int64
	if c.proc.GetTxnOperator().Txn().IsPessimistic() {
		var err error
		publicationTS, err = c.lockLineagePublicationRow(mode, advanceSnapshot)
		if err != nil {
			return 0, err
		}
	}
	if mode == lock.LockMode_Exclusive {
		// The write also serializes concurrent optimistic snapshot/PITR owners.
		return publicationTS, databranchutils.LockLineageOwnerPublication(func(sql string) error {
			return c.runSqlWithAccountId(sql, int32(catalog.System_Account))
		})
	}
	return publicationTS, nil
}

func (c *Compile) lockLineagePublicationRow(mode lock.LockMode, advanceSnapshot bool) (int64, error) {
	ctx := defines.AttachAccountId(c.proc.Ctx, catalog.System_Account)
	db, err := c.e.Database(ctx, catalog.MO_CATALOG, c.proc.GetTxnOperator())
	if err != nil {
		return 0, err
	}
	registry, err := db.Relation(ctx, catalog.MO_FEATURE_REGISTRY, nil)
	if err != nil {
		return 0, err
	}
	keys := batch.NewWithSize(1)
	keys.Vecs[0] = vector.NewVec(types.T_varchar.ToType())
	defer keys.Vecs[0].Free(c.proc.Mp())
	if err = vector.AppendBytes(keys.Vecs[0], []byte(databranchutils.LineageOwnerFeatureCode), false, c.proc.Mp()); err != nil {
		return 0, err
	}
	if err = lockop.LockCatalogRowsWithContext(ctx, c.e, c.proc,
		registry, keys, *keys.Vecs[0].GetType(), mode); err != nil {
		return 0, err
	}
	var publicationTS int64
	if advanceSnapshot {
		publicationTS, err = c.advanceAlterDataBranchLineageSnapshot()
		if err != nil {
			return 0, err
		}
	}
	current, err := db.Relation(ctx, catalog.MO_FEATURE_REGISTRY, nil)
	if err != nil {
		return 0, err
	}
	if current.GetTableID(ctx) != registry.GetTableID(ctx) {
		return 0, moerr.NewTxnNeedRetryWithDefChanged(ctx)
	}
	return publicationTS, nil
}

func alterCopyCatalogIDList(values []uint64) string {
	ids := make([]string, len(values))
	for i, id := range values {
		ids[i] = strconv.FormatUint(id, 10)
	}
	return strings.Join(ids, ",")
}

// Match each historical owner at the cut where its catalog contains a
// table from the lineage. A later snapshot of the same scope can be empty.
func alterCopyHistoricalSnapshotScope(tables []databranchutils.HistoricalSnapshotTable) string {
	if len(tables) == 0 {
		return ""
	}
	byAccount := make(map[uint64][]int64)
	byDatabase := make(map[uint64][]int64)
	for _, table := range tables {
		byAccount[table.AccountID] = append(byAccount[table.AccountID], table.SnapshotTS)
		byDatabase[table.DatabaseID] = append(byDatabase[table.DatabaseID], table.SnapshotTS)
	}
	var scopes []string
	for _, scope := range []struct {
		level string
		cuts  map[uint64][]int64
	}{{"account", byAccount}, {"database", byDatabase}} {
		for _, id := range slices.Sorted(maps.Keys(scope.cuts)) {
			timestamps := scope.cuts[id]
			slices.Sort(timestamps)
			timestamps = slices.Compact(timestamps)
			values := make([]string, len(timestamps))
			for i, ts := range timestamps {
				values[i] = strconv.FormatInt(ts, 10)
			}
			scopes = append(scopes, fmt.Sprintf("(level='%s' and obj_id=%d and ts in (%s))", scope.level, id, strings.Join(values, ",")))
		}
	}
	return " or " + strings.Join(scopes, " or ")
}

func alterCopySnapshotScope(account string, databaseID uint64, tableIDs []uint64, historicalScope string) string {
	return fmt.Sprintf(
		"(level='cluster' or (level='account' and account_name=%s) or "+
			"(level='database' and obj_id=%d) or (level='table' and obj_id in (%s))%s)",
		sqlquote.String(account), databaseID, alterCopyCatalogIDList(tableIDs), historicalScope,
	)
}

func alterCopySnapshotCatalogs(accountID uint32) []uint32 {
	if accountID == catalog.System_Account {
		return []uint32{catalog.System_Account}
	}
	return []uint32{catalog.System_Account, accountID}
}

// Plain COPY history stays within the current database. A logical branch
// records the account where its physical generation was created.
func (c *Compile) alterCopyHistoricalOwners(
	dag databranchutils.BranchReclaimDag, tableIDs []uint64, accountID uint32, databaseID uint64,
) (string, []uint32, error) {
	catalogs := alterCopySnapshotCatalogs(accountID)
	otherOwners := make(map[uint32]struct{})
	mixed := false
	for _, id := range tableIDs {
		node, ok := dag.Info[id]
		if ok && node.ParentTableID != 0 && node.Level != databranchutils.AlterLineageLevel {
			mixed = true
			if owner := uint32(node.Creator); owner != catalog.System_Account && owner != accountID {
				otherOwners[owner] = struct{}{}
			}
		}
	}
	if !mixed {
		return "", catalogs, nil
	}
	systemQuery := func(sql string) (executor.Result, error) {
		return c.runSqlWithResult(sql, int32(catalog.System_Account))
	}
	if len(otherOwners) > 0 {
		others, err := loadLineageSnapshotAccountIDs(systemQuery, nil, slices.Sorted(maps.Keys(otherOwners)))
		if err != nil {
			return "", nil, err
		}
		catalogs = append(catalogs, others...)
		slices.Sort(catalogs)
	}
	var sources []databranchutils.HistoricalSource
	for _, owner := range catalogs {
		matches, err := loadAlterDataBranchSnapshots(func(sql string) (executor.Result, error) {
			return c.runSqlWithResult(sql+fmt.Sprintf(
				" and ((level='database' and obj_id<>%d) or (level='account' and obj_id<>%d))", databaseID, accountID,
			), int32(owner))
		})
		if err != nil {
			return "", nil, err
		}
		sources = append(sources, matches...)
	}
	tables, err := loadAlterDataBranchSnapshotTables(systemQuery, sources, tableIDs)
	if err != nil {
		return "", nil, err
	}
	return alterCopyHistoricalSnapshotScope(tables), catalogs, nil
}

func (c *Compile) alterCopySnapshotOwnerExists(
	catalogs []uint32, predicate string, tableIDs []uint64, logicalID uint64, forUpdate bool,
) (bool, error) {
	sql := databranchutils.HistoricalSnapshotSourceSQL() + " and " + predicate
	if forUpdate {
		sql += " for update"
	}
	historicalQuery := func(sql string) (executor.Result, error) {
		return c.runSqlWithResult(sql, int32(catalog.System_Account))
	}
	for _, id := range catalogs {
		covered, err := alterCopySnapshotSourceExists(func(sql string) (executor.Result, error) {
			return c.runSqlWithResult(sql, int32(id))
		}, historicalQuery, sql, tableIDs, logicalID)
		if err != nil || covered {
			return covered, err
		}
	}
	return false, nil
}

// Named branch clones lock the same snapshot keys exclusively. An ALTER can
// share them in bounded exact batches routed to the owning lock service.
func (c *Compile) lockAlterCopySnapshots(accountID uint32, query string) error {
	result, err := c.runSqlWithResult(query, int32(accountID))
	if err != nil {
		result.Close()
		return err
	}
	defer result.Close()
	ctx := defines.AttachAccountId(c.proc.Ctx, accountID)
	db, err := c.e.Database(ctx, catalog.MO_CATALOG, c.proc.GetTxnOperator())
	if err != nil {
		return err
	}
	owners, err := db.Relation(ctx, catalog.MO_SNAPSHOTS, nil)
	if err != nil {
		return err
	}
	keys := batch.NewWithSize(1)
	result.ReadRows(func(rows int, vecs []*vector.Vector) bool {
		if rows == 0 {
			return true
		}
		keys.SetVector(0, vecs[0])
		err = lockop.LockCatalogRowsWithContext(ctx, c.e, c.proc,
			owners, keys, *vecs[0].GetType(), lock.LockMode_Shared)
		return err == nil
	})
	return err
}

// prepareSharedAlterCopyPublication fences owner creation through the registry
// lock. Re-read the owners after pinning their exact keys, then leave global
// expiration to ordinary compaction. The shared path never promotes G to X.
func (c *Compile) prepareSharedAlterCopyPublication(
	qry *plan.AlterTable, accountID uint32, oldID, databaseID uint64,
) (alterDataBranchLineagePlan, error) {
	lineage := alterDataBranchLineagePlan{scopedReplacement: true}
	dag, err := c.loadTableLineage(oldID)
	if err != nil {
		return lineage, err
	}
	logicalID := qry.GetTableDef().GetLogicalId()
	tableIDs := []uint64{oldID}
	catalogs := alterCopySnapshotCatalogs(accountID)
	var historicalScope string
	if len(dag.Info) != 0 {
		tableIDs, _ = dag.LineageComponent(oldID)
		historicalScope, catalogs, err = c.alterCopyHistoricalOwners(dag, tableIDs, accountID, databaseID)
		if err != nil {
			return lineage, err
		}
	}
	if logicalID != 0 && !slices.Contains(tableIDs, logicalID) {
		tableIDs = append(tableIDs, logicalID)
	}
	account := c.proc.GetSessionInfo().Account
	predicate := alterCopySnapshotScope(account, databaseID, tableIDs, historicalScope)
	query := fmt.Sprintf("select sname from %s.%s where kind='user' and %s order by sname", catalog.MO_CATALOG, catalog.MO_SNAPSHOTS, predicate)
	for _, owner := range catalogs {
		if err := c.lockAlterCopySnapshots(owner, query); err != nil {
			return lineage, err
		}
	}
	if _, err := c.advanceAlterDataBranchLineageSnapshot(); err != nil {
		return lineage, err
	}
	covered, err := c.alterCopySnapshotOwnerExists(catalogs, predicate, tableIDs, logicalID, false)
	if err != nil {
		return lineage, err
	}
	if !covered {
		covered, err = alterDataBranchHistoricalSourceExists(
			func(sql string) (executor.Result, error) {
				return c.runSqlWithResult(sql, int32(catalog.System_Account))
			},
			[]string{alterDataBranchHistoricalPitrSourceProbeSQL(account, databaseID, oldID, logicalID, false) + " for share"},
		)
		if err != nil {
			return lineage, err
		}
	}
	dag, err = c.loadTableLineage(oldID)
	if err != nil {
		return lineage, err
	}
	lineage.enabled = covered
	lineage.preserveHistoricalSource = covered
	if len(dag.Info) != 0 {
		component, liveLogical := dag.LineageComponent(oldID)
		if liveLogical {
			opts := c.proc.GetTxnOperator().TxnOptions()
			return lineage, validateAlterDataBranchLineageTxn(opts.GetByBegin(), opts.GetAutocommit(), true)
		}
		// An older owner can refer to a preceding generation under its
		// former name. Keep the chain until the normal owner-aware reclaim.
		lineage.enabled = covered || dag.SubtreeHasLiveNode(oldID)
		if dag.OnlyAlterHistory(component) {
			lineage.physicalSource = alterCopyPhysicalSource(dag, oldID)
		}
	}
	return lineage, validateAlterCopyLineageColumns(qry, lineage)
}

// alterCopyCurrentSource repeats the source check after an RC snapshot advance.
// Concurrent CREATEs with a foreign key may change its catalog definition even
// while the original table's data is locked.
func alterCopyCurrentSource(ctx context.Context, db engine.Database, planned *plan.TableDef, oldID uint64) (engine.Relation, error) {
	relation, err := db.Relation(ctx, planned.Name, nil)
	if err != nil {
		return nil, err
	}
	current := relation.GetTableDef(ctx)
	if current == nil {
		return nil, moerr.NewInternalError(ctx, "failed to read source table definition for ALTER COPY")
	}
	if relation.GetTableID(ctx) != oldID || current.TblId != planned.TblId || current.Version != planned.Version {
		return nil, moerr.NewTxnNeedRetryWithDefChanged(ctx)
	}
	return relation, nil
}

func (c *Compile) prepareAlterDataBranchLineage(
	oldTableID, logicalID, databaseID uint64,
) (alterDataBranchLineagePlan, error) {
	return c.inspectAlterDataBranchLineage(oldTableID, logicalID, databaseID, true)
}

func (c *Compile) inspectAlterDataBranchLineage(
	oldTableID, logicalID, databaseID uint64,
	forPublication bool,
) (alterDataBranchLineagePlan, error) {
	ownershipDAG, err := c.loadTableLineage(oldTableID)
	if err != nil {
		return alterDataBranchLineagePlan{}, err
	}
	hasLiveLineage := false
	scopedReplacement := forPublication
	participates := len(ownershipDAG.Info) != 0
	if participates {
		// ALTER-only rows preserve physical history for a snapshot or PITR but
		// are not logical data branches. Inspect the complete connected
		// component so an ALTER generation neither triggers a false transaction
		// restriction nor hides a live logical sibling behind an ancestor.
		component, liveLogical := ownershipDAG.LineageComponent(oldTableID)
		scopedReplacement = forPublication && ownershipDAG.OnlyAlterHistory(component)
		if liveLogical {
			op := c.proc.GetTxnOperator()
			opts := op.TxnOptions()
			// TRUNCATE commits the transaction that preceded the statement and
			// plans against a fresh operator. Preserve the client's explicit-
			// transaction origin across that boundary so a live data branch cannot
			// bypass the same safety check as ALTER.
			if !isExplicitAlterTxn(opts.GetByBegin(), opts.GetAutocommit()) {
				if topContext := c.proc.GetTopContext(); topContext != nil {
					fromExplicitTxn, _ := topContext.Value(
						defines.ImplicitCommitFromExplicitTxn{},
					).(bool)
					if fromExplicitTxn {
						opts.ByBegin = true
					}
				}
			}
			if err = validateAlterDataBranchLineageTxn(
				opts.GetByBegin(), opts.GetAutocommit(), op.Txn().IsPessimistic(),
			); err != nil {
				return alterDataBranchLineagePlan{}, err
			}
		}
		// A physical-only chain can be extended without retiring unrelated
		// history. Keep it intact until owner-aware GC, as for shared COPY.
		if forPublication && !scopedReplacement {
			if err = c.compactExpiredAlterDataBranchLineage(time.Time{}); err != nil {
				return alterDataBranchLineagePlan{}, err
			}
			ownershipDAG, err = c.loadAlterDataBranchDAG(false)
			if err != nil {
				return alterDataBranchLineagePlan{}, err
			}
		}
		hasLiveLineage = ownershipDAG.SubtreeHasLiveNode(oldTableID)
	}
	preserveHistoricalSource := false
	if !hasLiveLineage {
		if preserveHistoricalSource, err = c.alterTableHasHistoricalBranchSource(
			oldTableID, logicalID, databaseID, forPublication,
		); err != nil {
			return alterDataBranchLineagePlan{}, err
		}
		if !preserveHistoricalSource && participates {
			accountID, err := defines.GetAccountId(c.proc.Ctx)
			if err != nil {
				return alterDataBranchLineagePlan{}, err
			}
			tableIDs, _ := ownershipDAG.LineageComponent(oldTableID)
			scope, catalogs, err := c.alterCopyHistoricalOwners(ownershipDAG, tableIDs, accountID, databaseID)
			if err != nil {
				return alterDataBranchLineagePlan{}, err
			}
			if logicalID != 0 && !slices.Contains(tableIDs, logicalID) {
				tableIDs = append(tableIDs, logicalID)
			}
			predicate := alterCopySnapshotScope(c.proc.GetSessionInfo().Account, databaseID, tableIDs, scope)
			preserveHistoricalSource, err = c.alterCopySnapshotOwnerExists(catalogs, predicate, tableIDs, logicalID, forPublication)
			if err != nil {
				return alterDataBranchLineagePlan{}, err
			}
		}
		if !preserveHistoricalSource {
			return alterDataBranchLineagePlan{scopedReplacement: scopedReplacement}, nil
		}
	}

	lineage := alterDataBranchLineagePlan{
		enabled:                  true,
		scopedReplacement:        scopedReplacement,
		preserveHistoricalSource: preserveHistoricalSource,
	}
	if scopedReplacement {
		lineage.physicalSource = alterCopyPhysicalSource(ownershipDAG, oldTableID)
	}
	return lineage, nil
}

func (c *Compile) prepareAlterCopyPublication(
	qry *plan.AlterTable,
	oldID, databaseID uint64,
) (alterDataBranchLineagePlan, error) {
	logicalID := qry.GetTableDef().GetLogicalId()
	lineage, err := c.prepareAlterDataBranchLineage(oldID, logicalID, databaseID)
	if err != nil {
		return lineage, err
	}
	if !lineage.enabled {
		hasHistory, err := c.alterTableHasLatestHistoricalBranchSource(oldID, logicalID, databaseID)
		if err != nil {
			return lineage, err
		}
		lineage.enabled = hasHistory
		lineage.preserveHistoricalSource = hasHistory
		lineage.scopedReplacement = lineage.scopedReplacement && hasHistory
	}
	return lineage, validateAlterCopyLineageColumns(qry, lineage)
}

func validateAlterCopyLineageColumns(qry *plan.AlterTable, lineage alterDataBranchLineagePlan) error {
	if lineage.enabled {
		if columnName, replaced := alterCopySameStatementColumnReplacement(qry); replaced {
			return moerr.NewNotSupportedNoCtxf(
				"ALTER on a data-branch lineage cannot drop and add column '%s' in the same statement", columnName,
			)
		}
	}
	return nil
}

func validateAlterDataBranchLineageTxn(byBegin, autocommit, _ bool) error {
	if isExplicitAlterTxn(byBegin, autocommit) {
		return moerr.NewNotSupportedNoCtx(
			"ALTER on a data-branch lineage is not supported inside an explicit transaction",
		)
	}
	return nil
}

func shouldAdvanceAlterDataBranchLineageSnapshot(pessimistic, rcIsolation bool) bool {
	return pessimistic && rcIsolation
}

func (c *Compile) advanceAlterDataBranchLineageSnapshot() (int64, error) {
	return databranchutils.AdvanceLineageSnapshot(c.proc.Ctx, c.proc.GetTxnOperator())
}

type alterDataBranchQuery func(string) (executor.Result, error)

func loadAlterDataBranchDAGWithQuery(
	query alterDataBranchQuery,
	forUpdate bool,
) (databranchutils.BranchReclaimDag, error) {
	suffix := ""
	if forUpdate {
		suffix = " for update"
	}
	return loadAlterDataBranchDAGRows(query, suffix)
}

func loadAlterDataBranchDAGRows(query alterDataBranchQuery, suffix string) (databranchutils.BranchReclaimDag, error) {
	res, err := query(fmt.Sprintf(
		"select table_id, p_table_id, clone_ts, creator, level, table_deleted from %s.%s%s",
		catalog.MO_CATALOG, catalog.MO_BRANCH_METADATA, suffix,
	))
	if err != nil {
		return databranchutils.BranchReclaimDag{}, err
	}
	defer res.Close()
	rows := make([]databranchutils.DataBranchMetadata, 0, res.AffectedRows)
	res.ReadRows(func(rowCount int, cols []*vector.Vector) bool {
		if rowCount == 0 {
			return true
		}
		tableIDs := vector.MustFixedColNoTypeCheck[uint64](cols[0])
		parentIDs := vector.MustFixedColNoTypeCheck[uint64](cols[1])
		cloneTSs := vector.MustFixedColNoTypeCheck[int64](cols[2])
		creators := vector.MustFixedColNoTypeCheck[uint64](cols[3])
		levels := executor.GetStringRows(cols[4])
		deleted := vector.MustFixedColNoTypeCheck[bool](cols[5])
		for i := range tableIDs {
			rows = append(rows, databranchutils.DataBranchMetadata{
				TableID:      tableIDs[i],
				PTableID:     parentIDs[i],
				CloneTS:      cloneTSs[i],
				Creator:      creators[i],
				Level:        levels[i],
				TableDeleted: deleted[i],
			})
		}
		return true
	})
	return databranchutils.NewBranchReclaimDag(rows), nil
}

func (c *Compile) loadAlterDataBranchDAG(forUpdate bool) (databranchutils.BranchReclaimDag, error) {
	return loadAlterDataBranchDAGWithQuery(func(sql string) (executor.Result, error) {
		return c.runSqlWithResult(sql, int32(catalog.System_Account))
	}, forUpdate)
}

func loadAlterDataBranchLineageEdgesWithQuery(
	query alterDataBranchQuery, sql string,
) (map[uint64]databranchutils.HistoricalLineageEdge, error) {
	res, err := query(sql)
	if err != nil {
		return nil, err
	}
	defer res.Close()
	edges := make(map[uint64]databranchutils.HistoricalLineageEdge, res.AffectedRows)
	res.ReadRows(func(rowCount int, cols []*vector.Vector) bool {
		if rowCount == 0 {
			return true
		}
		names := executor.GetStringRows(cols[0])
		cloneTSs := vector.MustFixedColNoTypeCheck[int64](cols[1])
		accounts := executor.GetStringRows(cols[2])
		databases := executor.GetStringRows(cols[3])
		tables := executor.GetStringRows(cols[4])
		parentIDs := vector.MustFixedColNoTypeCheck[uint64](cols[5])
		for i, name := range names {
			childID, ok := databranchutils.ParseBranchSnapshotName(name)
			if !ok {
				continue
			}
			edges[childID] = databranchutils.HistoricalLineageEdge{
				ChildTableID:  childID,
				ParentTableID: parentIDs[i],
				CloneTS:       cloneTSs[i],
				AccountName:   accounts[i],
				DatabaseName:  databases[i],
				TableName:     tables[i],
			}
		}
		return true
	})
	return edges, nil
}

func alterDataBranchLineageEdgeSQL() string {
	return fmt.Sprintf(
		"select sname, ts, account_name, database_name, table_name, obj_id from %s.%s where kind = '%s'",
		catalog.MO_CATALOG, catalog.MO_SNAPSHOTS, databranchutils.BranchSnapshotKind,
	)
}

func alterDataBranchSnapshotSourceSQL() string {
	return databranchutils.HistoricalSnapshotSourceSQL()
}

func alterDataBranchPitrSourceSQL() string {
	return fmt.Sprintf(
		"select level, account_name, database_name, table_name, obj_id, pitr_length, pitr_unit from %s.%s where pitr_status = 1",
		catalog.MO_CATALOG, catalog.MO_PITR,
	)
}

func (c *Compile) loadAlterDataBranchLineageEdges() (
	map[uint64]databranchutils.HistoricalLineageEdge,
	error,
) {
	return loadAlterDataBranchLineageEdgesWithQuery(func(sql string) (executor.Result, error) {
		return c.runSqlWithResult(sql, int32(catalog.System_Account))
	}, alterDataBranchLineageEdgeSQL())
}

func appendAlterDataBranchHistoricalSources(
	res executor.Result,
	oldestTS func(int, []*vector.Vector) (int64, error),
	columnOffset int,
	sources *[]databranchutils.HistoricalSource,
) error {
	var loadErr error
	res.ReadRows(func(rowCount int, cols []*vector.Vector) bool {
		if rowCount == 0 {
			return true
		}
		levels := executor.GetStringRows(cols[columnOffset])
		accounts := executor.GetStringRows(cols[columnOffset+1])
		databases := executor.GetStringRows(cols[columnOffset+2])
		tables := executor.GetStringRows(cols[columnOffset+3])
		objectIDs := vector.MustFixedColNoTypeCheck[uint64](cols[columnOffset+4])
		for i := range levels {
			lowerBound, err := oldestTS(i, cols)
			if err != nil {
				loadErr = err
				return false
			}
			*sources = append(*sources, databranchutils.HistoricalSource{
				Level:        levels[i],
				AccountName:  accounts[i],
				DatabaseName: databases[i],
				TableName:    tables[i],
				ObjectID:     objectIDs[i],
				OldestTS:     lowerBound,
			})
		}
		return true
	})
	return loadErr
}

func loadAlterDataBranchSnapshots(
	query alterDataBranchQuery,
) ([]databranchutils.HistoricalSource, error) {
	return readAlterDataBranchSnapshots(query, alterDataBranchSnapshotSourceSQL())
}

func readAlterDataBranchSnapshots(
	query alterDataBranchQuery, sql string,
) ([]databranchutils.HistoricalSource, error) {
	res, err := query(sql)
	defer res.Close()
	if err != nil {
		return nil, err
	}
	var sources []databranchutils.HistoricalSource
	err = appendAlterDataBranchHistoricalSources(
		res,
		func(i int, cols []*vector.Vector) (int64, error) {
			return vector.MustFixedColNoTypeCheck[int64](cols[0])[i], nil
		},
		1,
		&sources,
	)
	for i := range sources {
		sources[i].UserSnapshot = true
	}
	return sources, err
}

func loadAlterDataBranchSnapshotTables(
	query alterDataBranchQuery, sources []databranchutils.HistoricalSource, tableIDs []uint64,
) ([]databranchutils.HistoricalSnapshotTable, error) {
	var tables []databranchutils.HistoricalSnapshotTable
	for _, sql := range databranchutils.HistoricalSnapshotTableQueries(sources, tableIDs, 0) {
		res, err := query(sql)
		if err != nil {
			res.Close()
			return nil, err
		}
		res.ReadRows(func(rows int, cols []*vector.Vector) bool {
			if rows == 0 {
				return true
			}
			timestamps := vector.MustFixedColNoTypeCheck[int64](cols[0])
			accounts := vector.MustFixedColNoTypeCheck[uint64](cols[1])
			databases := vector.MustFixedColNoTypeCheck[uint64](cols[2])
			ids := vector.MustFixedColNoTypeCheck[uint64](cols[3])
			for i, id := range ids {
				tables = append(tables, databranchutils.HistoricalSnapshotTable{SnapshotTS: timestamps[i], AccountID: accounts[i], DatabaseID: databases[i], TableID: id})
			}
			return true
		})
		res.Close()
	}
	return tables, nil
}

func loadAlterDataBranchHistoricalSourcesWithQuery(
	query alterDataBranchQuery, now time.Time,
) ([]databranchutils.HistoricalSource, error) {
	sources, err := loadAlterDataBranchSnapshots(query)
	if err != nil {
		return nil, err
	}

	res, err := query(alterDataBranchPitrSourceSQL())
	if err != nil {
		return nil, err
	}
	err = appendAlterDataBranchHistoricalSources(
		res,
		func(i int, cols []*vector.Vector) (int64, error) {
			lengths := vector.MustFixedColWithTypeCheck[uint8](cols[5])
			units := executor.GetStringRows(cols[6])
			return databranchutils.PitrRetentionLowerBound(now, int(lengths[i]), units[i])
		},
		0,
		&sources,
	)
	res.Close()
	if err != nil {
		return nil, err
	}
	return sources, nil
}

func loadLineageSnapshotAccountIDs(query alterDataBranchQuery, accounts []string, branchOwners []uint32) ([]uint32, error) {
	res, err := query(databranchutils.LineageSnapshotAccountsSQL(accounts, branchOwners...))
	if err != nil {
		res.Close()
		return nil, err
	}
	defer res.Close()
	var ids []uint32
	res.ReadRows(func(rows int, cols []*vector.Vector) bool {
		if rows != 0 {
			for _, id := range vector.MustFixedColNoTypeCheck[int32](cols[0]) {
				ids = append(ids, uint32(id))
			}
		}
		return true
	})
	return ids, nil
}

type lineageCatalogQuery func(uint32, string) (executor.Result, error)

func (query lineageCatalogQuery) system(sql string) (executor.Result, error) {
	return query(catalog.System_Account, sql)
}

func (query lineageCatalogQuery) tenantSnapshots(accounts []string, branchOwners []uint32) ([]databranchutils.HistoricalSource, error) {
	ids, err := loadLineageSnapshotAccountIDs(query.system, accounts, branchOwners)
	if err != nil {
		return nil, err
	}
	var local []databranchutils.HistoricalSource
	for _, id := range ids {
		snapshots, err := loadAlterDataBranchSnapshots(func(sql string) (executor.Result, error) {
			return query(id, sql)
		})
		if err != nil {
			return nil, err
		}
		local = append(local, snapshots...)
	}
	return local, nil
}

func completeAlterLineageCompactionPlan(
	dag databranchutils.BranchReclaimDag, edges map[uint64]databranchutils.HistoricalLineageEdge,
	now time.Time, query lineageCatalogQuery,
) (databranchutils.AlterLineageCompactionPlan, error) {
	sources, err := loadAlterDataBranchHistoricalSourcesWithQuery(query.system, now)
	if err != nil {
		return databranchutils.AlterLineageCompactionPlan{}, err
	}
	return databranchutils.CompleteAlterLineageCompactionPlan(dag, edges, sources, query.tenantSnapshots,
		func(sources []databranchutils.HistoricalSource, tableIDs []uint64) ([]databranchutils.HistoricalSnapshotTable, error) {
			return loadAlterDataBranchSnapshotTables(query.system, sources, tableIDs)
		},
	)
}

func (c *Compile) planAlterLineageCompaction(
	dag databranchutils.BranchReclaimDag, edges map[uint64]databranchutils.HistoricalLineageEdge, now time.Time,
) (databranchutils.AlterLineageCompactionPlan, error) {
	return completeAlterLineageCompactionPlan(dag, edges, now, func(accountID uint32, sql string) (executor.Result, error) {
		return c.runSqlWithResult(sql, int32(accountID))
	})
}

// Logical branch changes still reclaim synchronously under the graph lock.
// Ordinary physical history expires through owner removal or periodic GC.
func (c *Compile) compactExpiredAlterDataBranchLineage(now time.Time) error {
	dag, err := c.loadAlterDataBranchDAG(true)
	if err != nil {
		return err
	}
	if len(dag.Info) == 0 {
		return nil
	}
	if now.IsZero() {
		now = c.proc.GetTxnOperator().SnapshotTS().ToStdTime().UTC()
	}
	edges, err := c.loadAlterDataBranchLineageEdges()
	if err != nil {
		return err
	}
	plan, err := c.planAlterLineageCompaction(dag, edges, now)
	if err != nil {
		return err
	}
	if len(plan.TableIDs) == 0 {
		return nil
	}
	if err = c.runSqlWithSystemTenant(
		databranchutils.BuildAlterLineageSnapshotDeleteSQL(plan.SnapshotNames),
	); err != nil {
		return err
	}
	return c.runSqlWithSystemTenant(
		databranchutils.BuildAlterLineageMetadataDeleteSQL(plan.TableIDs),
	)
}

func alterDataBranchLineageMetadata(
	dag databranchutils.BranchReclaimDag,
	oldTableID uint64,
) (creator uint32, level string) {
	meta, ok := dag.Info[oldTableID]
	if !ok || meta.Deleted {
		return catalog.System_Account, databranchutils.AlterLineageLevel
	}
	return uint32(meta.Creator), databranchutils.NextAlterLineageLevel(meta.Level)
}

func alterCopyPhysicalSource(dag databranchutils.BranchReclaimDag, id uint64) *databranchutils.BranchReclaimNode {
	node, ok := dag.Info[id]
	if !ok || node.Deleted || node.Level != databranchutils.AlterLineageLevel {
		return nil
	}
	return &node
}

// A locking SELECT would turn even an unrelated commit by the previous
// holder into a statement retry after COPY. Take the same primary-key lock
// directly. The caller must recheck the source definition after a refresh
// and compare the locked edge with the publication probe before using it.
func (c *Compile) lockAlterCopyHistory(id uint64, shared bool) (bool, error) {
	ctx := defines.AttachAccountId(c.proc.Ctx, catalog.System_Account)
	op := c.proc.GetTxnOperator()
	db, err := c.e.Database(ctx, catalog.MO_CATALOG, op)
	if err != nil {
		return false, err
	}
	metadata, err := db.Relation(ctx, catalog.MO_BRANCH_METADATA, nil)
	if err != nil {
		return false, err
	}
	keys := batch.NewWithSize(1)
	keys.Vecs[0] = vector.NewVec(types.T_uint64.ToType())
	defer keys.Vecs[0].Free(c.proc.Mp())
	if err = vector.AppendFixed(keys.Vecs[0], id, false, c.proc.Mp()); err != nil {
		return false, err
	}
	before := op.SnapshotTS()
	if err = lockop.LockCatalogRowsWithContext(ctx, c.e, c.proc,
		metadata, keys, *keys.Vecs[0].GetType(), lock.LockMode_Exclusive); err != nil {
		return false, err
	}
	after := op.SnapshotTS()
	if !shared && !before.Less(after) {
		return false, nil
	}
	// Refresh the workspace as well as the operator before reading under
	// the lock. Shared publication already needs this barrier after COPY.
	if _, err = c.advanceAlterDataBranchLineageSnapshot(); err != nil {
		return false, err
	}
	current, err := db.Relation(ctx, catalog.MO_BRANCH_METADATA, nil)
	if err != nil {
		return false, err
	}
	if current.GetTableID(ctx) != metadata.GetTableID(ctx) {
		return false, moerr.NewTxnNeedRetryWithDefChanged(ctx)
	}
	return true, nil
}

// preserveAlterDataBranchLineage models ALTER's copy-and-swap as a lineage
// edge whenever the old physical table has a live branch descendant. The
// matching snapshot pins the old generation until every later generation and
// descendant has been dropped.
func (c *Compile) preserveAlterDataBranchLineage(
	plan alterDataBranchLineagePlan,
	lockedSource *databranchutils.BranchReclaimNode,
	oldTableID, newTableID uint64,
	databaseName, tableName string,
) error {
	if !plan.enabled {
		if plan.scopedReplacement {
			return nil
		}
		dag, err := c.loadTableLineage(oldTableID)
		if err != nil || len(dag.Info) == 0 {
			return err
		}
	}
	var dag databranchutils.BranchReclaimDag
	var err error
	if plan.scopedReplacement {
		// Only the source row supplies the successor's creator and level.
		// Lock it against reclaim without blocking disjoint components.
		filter := fmt.Sprintf(" where table_id = %d", oldTableID)
		if lockedSource == nil {
			filter += " for update"
		}
		dag, err = loadAlterDataBranchDAGRows(func(sql string) (executor.Result, error) {
			return c.runSqlWithResult(sql, int32(catalog.System_Account))
		}, filter)
	} else {
		dag, err = c.loadAlterDataBranchDAG(true)
	}
	if err != nil {
		return err
	}
	if lockedSource != nil {
		if current, ok := dag.Info[oldTableID]; !ok || current != *lockedSource {
			return moerr.NewTxnNeedRetryWithDefChanged(c.proc.Ctx)
		}
	}
	if !plan.scopedReplacement && !plan.preserveHistoricalSource && !dag.SubtreeHasLiveNode(oldTableID) {
		return nil
	}
	if !plan.enabled {
		return moerr.NewTxnNeedRetryWithDefChanged(c.proc.Ctx)
	}

	snapshotID, err := uuid.NewV7()
	if err != nil {
		return err
	}
	creator, lineageLevel := alterDataBranchLineageMetadata(dag, oldTableID)
	metadataSQL, snapshotSQL := buildAlterDataBranchLineageSQL(
		oldTableID, newTableID, plan.cloneTS, creator, lineageLevel,
		c.proc.GetSessionInfo().Account, databaseName, tableName, snapshotID.String(),
	)
	if err = c.runSqlWithSystemTenant(metadataSQL); err != nil {
		return err
	}
	if err = c.runSqlWithSystemTenant(snapshotSQL); err != nil {
		return err
	}
	logutil.Info("DataBranch-Alter-Lineage-Preserved",
		zap.Uint64("old-table-id", oldTableID),
		zap.Uint64("new-table-id", newTableID),
		zap.Int64("clone-ts", plan.cloneTS),
	)
	return nil
}

func convertDBEOB(ctx context.Context, e error, name string) error {
	if moerr.IsMoErrCode(e, moerr.OkExpectedEOB) {
		return moerr.NewBadDB(ctx, name)
	}
	return e
}

func convertDBEOBToNoSuchTable(ctx context.Context, e error, dbName, tblName string) error {
	if moerr.IsMoErrCode(e, moerr.OkExpectedEOB) {
		return moerr.NewNoSuchTable(ctx, dbName, tblName)
	}
	return e
}

type alterCopyAutoIncrementCleanup struct {
	c                 *Compile
	tableIDs          []uint64
	tracked           map[uint64]struct{}
	publishTempRename func() error
}

func newAlterCopyAutoIncrementCleanup(c *Compile) *alterCopyAutoIncrementCleanup {
	return &alterCopyAutoIncrementCleanup{
		c:       c,
		tracked: make(map[uint64]struct{}),
	}
}

func (cleanup *alterCopyAutoIncrementCleanup) track(tableID uint64) {
	if _, ok := cleanup.tracked[tableID]; ok {
		return
	}
	cleanup.tracked[tableID] = struct{}{}
	cleanup.tableIDs = append(cleanup.tableIDs, tableID)
}

func (cleanup *alterCopyAutoIncrementCleanup) finish(statementErr *error) {
	if *statementErr == nil && cleanup.c.proc.Ctx != nil {
		*statementErr = cleanup.c.proc.Ctx.Err()
	}
	// Alias publication can fail. Retain statement-level allocator restore
	// history until the temporary rename has succeeded.
	if *statementErr == nil && cleanup.publishTempRename != nil {
		*statementErr = cleanup.publishTempRename()
	}
	if len(cleanup.tableIDs) == 0 {
		return
	}

	ctx := cleanup.c.proc.Ctx
	if ctx == nil {
		ctx = context.Background()
	} else {
		ctx = context.WithoutCancel(ctx)
	}
	svc := incrservice.GetAutoIncrementService(cleanup.c.proc.GetService())
	statementFailed := *statementErr != nil
	var cleanupErr error
	for _, tableID := range cleanup.tableIDs {
		var err error
		if statementFailed {
			err = svc.DiscardOffsetReset(ctx, tableID, cleanup.c.proc.GetTxnOperator())
		} else {
			err = incrservice.CommitOffsetReset(ctx, svc, tableID, cleanup.c.proc.GetTxnOperator())
		}
		cleanupErr = errors.Join(cleanupErr, err)
	}
	if cleanupErr == nil {
		return
	}
	if _, ok := (*statementErr).(*moerr.Error); ok {
		cleanup.c.proc.Error(
			ctx,
			"alter.table.discard.auto.increment.reset",
			zap.Error(cleanupErr),
		)
		return
	}
	*statementErr = errors.Join(*statementErr, cleanupErr)
}

func shouldEnableAlterCopyPipelineFlush(opt *plan.AlterCopyOpt) bool {
	return opt != nil && opt.SkipPkDedup
}

func alterCopyVisibleColumns(cols []*plan.ColDef) (map[string]*plan.ColDef, bool) {
	byName := make(map[string]*plan.ColDef, len(cols))
	for _, col := range cols {
		if col == nil || col.Hidden {
			continue
		}
		name := sqlcompat.ToLower(col.Name)
		if name == "" || byName[name] != nil {
			return nil, false
		}
		byName[name] = col
	}
	return byName, true
}

// Only precheck source rows when the copied PK columns keep value-preserving
// definitions. If ALTER changes the key value during copy, insert-time dedup
// must remain enabled for the target table.
func getAlterCopyPkPrecheck(qry *plan.AlterTable) (pkCols []string, checkNotNull bool) {
	if qry == nil || qry.TableDef == nil || qry.CopyTableDef == nil ||
		qry.Options == nil || qry.Options.GetSkipPkDedup() {
		return nil, false
	}

	pkCols = plan2.AlterCopyPrimaryKeyParts(qry.CopyTableDef.Pkey)
	if len(pkCols) == 0 {
		return nil, false
	}
	oldCols, ok := alterCopyVisibleColumns(qry.TableDef.Cols)
	if !ok {
		return nil, false
	}
	newCols, ok := alterCopyVisibleColumns(qry.CopyTableDef.Cols)
	if !ok {
		return nil, false
	}
	oldIDs := make(map[uint64]struct{}, len(oldCols))
	for _, col := range oldCols {
		if _, exists := oldIDs[col.ColId]; exists {
			return nil, false
		}
		oldIDs[col.ColId] = struct{}{}
	}
	seenParts := make(map[string]struct{}, len(pkCols))
	for _, colName := range pkCols {
		name := sqlcompat.ToLower(colName)
		if name == "" {
			return nil, false
		}
		if _, exists := seenParts[name]; exists {
			return nil, false
		}
		seenParts[name] = struct{}{}
		oldCol, newCol := oldCols[name], newCols[name]
		if !plan2.AlterCopyKeyColumnValueUnchanged(oldCol, newCol, false) ||
			oldCol.ColId == plan2.UnKnownColId || oldCol.ColId != newCol.ColId || oldCol.Seqnum != newCol.Seqnum {
			return nil, false
		}
		mapped := qry.ChangeTblColIdMap[oldCol.ColId]
		if mapped == nil || !plan2.SameColumnName(mapped.Name, newCol.Name) {
			return nil, false
		}
		// Floating-point key identity is bit-preserving, unlike SQL GROUP BY.
		if typ := types.T(newCol.Typ.Id); typ == types.T_float32 || typ == types.T_float64 {
			return nil, false
		}
		if !plan2.AlterCopyColumnNotNull(oldCol) {
			if oldCol.Typ.AutoIncr {
				return nil, false
			}
			checkNotNull = true
		}
	}
	return pkCols, checkNotNull
}

func alterCopySameStatementColumnReplacement(qry *plan.AlterTable) (string, bool) {
	if qry == nil || qry.TableDef == nil || qry.CopyTableDef == nil {
		return "", false
	}
	for _, oldCol := range qry.TableDef.Cols {
		if oldCol == nil || oldCol.Hidden {
			continue
		}
		newCol := plan2.FindColumn(qry.CopyTableDef.Cols, oldCol.Name)
		if newCol != nil &&
			(oldCol.ColId != newCol.ColId || oldCol.Seqnum != newCol.Seqnum) {
			return newCol.Name, true
		}
	}

	removed := false
	for _, oldCol := range qry.TableDef.Cols {
		if oldCol == nil || oldCol.Hidden {
			continue
		}
		if _, ok := qry.ChangeTblColIdMap[oldCol.ColId]; !ok {
			removed = true
		}
	}
	if !removed {
		return "", false
	}
	for _, newCol := range qry.CopyTableDef.Cols {
		if newCol == nil || newCol.Hidden {
			continue
		}
		inherited := false
		for _, mappedCol := range qry.ChangeTblColIdMap {
			if mappedCol != nil && plan2.SameColumnName(mappedCol.Name, newCol.Name) {
				inherited = true
				break
			}
		}
		if !inherited {
			return newCol.Name, true
		}
	}
	return "", false
}

func quoteAlterCopyIdentifier(name string) string {
	return "`" + strings.ReplaceAll(name, "`", "``") + "`"
}

func quoteAlterCopyTableName(dbName, tblName string) string {
	return quoteAlterCopyIdentifier(dbName) + "." + quoteAlterCopyIdentifier(tblName)
}

func buildAlterCopyPkNullCheckSQL(dbName, tblName string, pkCols []string) string {
	selectCols := make([]string, 0, len(pkCols))
	nullPredicates := make([]string, 0, len(pkCols))
	for _, col := range pkCols {
		quotedCol := quoteAlterCopyIdentifier(col)
		selectCols = append(selectCols, quotedCol)
		nullPredicates = append(nullPredicates, quotedCol+" IS NULL")
	}
	return fmt.Sprintf("SELECT %s FROM %s WHERE %s LIMIT 1",
		strings.Join(selectCols, ", "),
		quoteAlterCopyTableName(dbName, tblName),
		strings.Join(nullPredicates, " OR "),
	)
}

func buildAlterCopyPkDuplicateCheckSQL(dbName, tblName string, pkCols []string) string {
	groupByCols := make([]string, 0, len(pkCols))
	for _, col := range pkCols {
		groupByCols = append(groupByCols, quoteAlterCopyIdentifier(col))
	}
	groupBy := strings.Join(groupByCols, ", ")
	return fmt.Sprintf("SELECT %s FROM %s GROUP BY %s HAVING count(*) > 1 LIMIT 1",
		groupBy,
		quoteAlterCopyTableName(dbName, tblName),
		groupBy,
	)
}

func firstAlterCopyResultRow(res executor.Result, colCount int) ([]string, []bool, bool) {
	for _, bat := range res.Batches {
		if bat == nil || bat.RowCount() == 0 {
			continue
		}

		values := make([]string, colCount)
		nulls := make([]bool, colCount)
		for i := 0; i < colCount; i++ {
			if i >= len(bat.Vecs) || bat.Vecs[i] == nil || bat.Vecs[i].Length() == 0 {
				continue
			}
			nulls[i] = bat.Vecs[i].IsNull(0)
			if nulls[i] {
				values[i] = "null"
				continue
			}
			values[i] = bat.Vecs[i].RowToString(0)
		}
		return values, nulls, true
	}
	return nil, nil, false
}

func formatAlterCopyPkValue(values []string) string {
	if len(values) == 1 {
		return values[0]
	}
	return "(" + strings.Join(values, ",") + ")"
}

func alterCopyDedupColName(pkCols []string) string {
	if len(pkCols) == 1 {
		return pkCols[0]
	}
	return "(" + strings.Join(pkCols, ",") + ")"
}

// A MASTER key embeds the catalog sequence number of its column. CREATE may
// assign different numbers than those carried by the logical replacement plan.
func alterCopyMasterOptions(
	ctx context.Context, opt *plan.AlterCopyOpt, planned, replica *plan.TableDef,
	sourceDef func(context.Context) *plan.TableDef,
) (*plan.AlterCopyOpt, error) {
	if len(opt.GetSkipIndexesCopy()) == 0 {
		return opt, nil
	}
	effective := opt
	var source *plan.TableDef
	for _, index := range planned.Indexes {
		if !opt.SkipIndexesCopy[index.IndexName] || !catalog.IsMasterIndexAlgo(index.IndexAlgo) {
			continue
		}
		// Partition index rows are populated from each replacement partition.
		if !features.IsPartitioned(replica.FeatureFlag) {
			if source == nil {
				source = sourceDef(ctx)
				if source == nil || source.TblId != planned.TblId || source.Version != planned.Version {
					return nil, moerr.NewTxnNeedRetryWithDefChanged(ctx)
				}
			}
			if masterIndexSeqnumsMatch(index, source, replica) {
				continue
			}
		}
		if effective == opt {
			copyOpt := *opt
			copyOpt.SkipIndexesCopy = maps.Clone(opt.SkipIndexesCopy)
			effective = &copyOpt
		}
		delete(effective.SkipIndexesCopy, index.IndexName)
	}
	return effective, nil
}

func masterIndexSeqnumsMatch(index *plan.IndexDef, from, to *plan.TableDef) bool {
	for _, name := range index.Parts {
		a, okA := from.Name2ColIndex[name]
		b, okB := to.Name2ColIndex[name]
		if !okA || !okB || from.Cols[a].Seqnum != to.Cols[b].Seqnum {
			return false
		}
	}
	return true
}

func (c *Compile) precheckAlterCopyPkDedup(dbName, tblName string, qry *plan.AlterTable) (*plan.AlterCopyOpt, error) {
	if qry == nil || qry.Options == nil {
		return nil, nil
	}
	if qry.Options.GetSkipPkDedup() {
		return qry.Options, nil
	}

	pkCols, checkNotNull := getAlterCopyPkPrecheck(qry)
	if len(pkCols) == 0 {
		return qry.Options, nil
	}

	// Prove PK validity on the source snapshot first, then let insert-copy avoid
	// building the target-side PK dedup hash table for the full backfill.
	if checkNotNull {
		nullCheckSQL := buildAlterCopyPkNullCheckSQL(dbName, tblName, pkCols)
		nullCheckRes, err := c.runSqlWithResultAndOptions(nullCheckSQL, NoAccountId, executor.StatementOption{}.WithDisableLog())
		if err != nil {
			c.proc.Errorf(c.proc.Ctx, "alter copy primary key null check failed, sql is %s", nullCheckSQL)
			return nil, err
		}
		defer nullCheckRes.Close()

		if _, nulls, ok := firstAlterCopyResultRow(nullCheckRes, len(pkCols)); ok {
			for i, isNull := range nulls {
				if isNull {
					return nil, moerr.NewBadNullError(c.proc.Ctx, pkCols[i])
				}
			}
			return nil, moerr.NewBadNullError(c.proc.Ctx, pkCols[0])
		}
	}

	duplicateCheckSQL := buildAlterCopyPkDuplicateCheckSQL(dbName, tblName, pkCols)
	duplicateCheckRes, err := c.runSqlWithResultAndOptions(duplicateCheckSQL, NoAccountId, executor.StatementOption{}.WithDisableLog())
	if err != nil {
		c.proc.Errorf(c.proc.Ctx, "alter copy primary key duplicate check failed, sql is %s", duplicateCheckSQL)
		return nil, err
	}
	defer duplicateCheckRes.Close()

	if values, _, ok := firstAlterCopyResultRow(duplicateCheckRes, len(pkCols)); ok {
		return nil, moerr.NewDuplicateEntry(c.proc.Ctx, formatAlterCopyPkValue(values), alterCopyDedupColName(pkCols))
	}

	opt := *qry.Options
	if opt.TargetTableName == "" {
		opt.TargetTableName = qry.CopyTableDef.GetName()
	}
	opt.SkipPkDedup = true
	return &opt, nil
}

// checkAlterCopyNewPluginIndexes enforces plugin admission for definitions that
// do not descend from a source backing table. A rename retains that identity;
// a new definition using a released logical name has a different identity.
func (c *Compile) checkAlterCopyNewPluginIndexes(oldTableDef, copyTableDef *plan.TableDef) error {
	oldIndexes := make(map[string]*plan.IndexDef, len(oldTableDef.Indexes))
	for _, index := range oldTableDef.Indexes {
		if index.IndexTableName != "" {
			oldIndexes[index.IndexTableName] = index
		}
	}
	checked := make(map[string]bool)
	for _, index := range copyTableDef.Indexes {
		plugin, ok := indexplugin.Get(index.IndexAlgo)
		if !ok {
			continue
		}
		flag := plugin.Catalog().ExperimentalFlag()
		if flag == "" || checked[flag] {
			continue
		}
		if old := oldIndexes[index.IndexTableName]; old != nil &&
			strings.EqualFold(old.IndexAlgo, index.IndexAlgo) && strings.EqualFold(old.IndexAlgoTableType, index.IndexAlgoTableType) {
			continue
		}
		enabled, err := c.isExperimentalFlagEnabled(flag)
		if err != nil {
			return err
		}
		if !enabled {
			return moerr.NewInternalError(c.proc.Ctx, fmt.Sprintf("%s is not enabled", flag))
		}
		checked[flag] = true
	}
	return nil
}

// Preserve index properties which cannot be represented by the CREATE TABLE
// statement used to make the copy. Keep the new definition's ordinary options:
// ALTER may have legitimately changed column names in those options.
func (c *Compile) preserveAlterCopyIndexMetadata(src, copyDef *plan.TableDef, sourceID uint64, target engine.Relation) error {
	type indexKey struct{ name, algo, tableType string }
	// COPY retains the original hidden-table identity until it executes
	// CREATE. A logical name may have changed or been reused by then.
	sourceIndexes := make(map[string]*plan.IndexDef, len(src.Indexes))
	for _, index := range src.Indexes {
		if index.IndexTableName != "" {
			sourceIndexes[index.IndexTableName] = index
		}
	}
	surviving := make(map[indexKey]*plan.IndexDef, len(copyDef.Indexes))
	survivingNames := make(map[string]string)
	plannedNames := make(map[string]string, len(copyDef.Indexes))
	restoreSpelling := false
	for _, index := range copyDef.Indexes {
		name := sqlcompat.ToLower(index.IndexName)
		plannedNames[name] = index.IndexName
		restoreSpelling = restoreSpelling || name != index.IndexName
		old := sourceIndexes[index.IndexTableName]
		if old != nil && strings.EqualFold(old.IndexAlgo, index.IndexAlgo) && strings.EqualFold(old.IndexAlgoTableType, index.IndexAlgoTableType) {
			key := indexKey{name, strings.ToLower(index.IndexAlgo), strings.ToLower(index.IndexAlgoTableType)}
			surviving[key] = old
			survivingNames[sqlcompat.ToLower(old.IndexName)] = index.IndexName
		}
	}
	if len(surviving) == 0 && !restoreSpelling {
		return nil
	}
	constraint, err := GetConstraintDef(c.proc.Ctx, target)
	if err != nil {
		return err
	}
	targetID := target.GetTableID(c.proc.Ctx)
	changed := false
	if constraint != nil {
		for _, entry := range constraint.Cts {
			indexes, ok := entry.(*engine.IndexDef)
			if !ok {
				continue
			}
			for _, index := range indexes.Indexes {
				key := indexKey{sqlcompat.ToLower(index.IndexName), strings.ToLower(index.IndexAlgo), strings.ToLower(index.IndexAlgoTableType)}
				// CREATE folds names when it re-parses the temporary DDL.
				// Restore the planned spelling before publishing the copy, including
				// RENAME INDEX destinations. Direct ADD INDEX names are already
				// folded by the parser.
				if name, ok := plannedNames[key.name]; ok && index.IndexName != name {
					sql := fmt.Sprintf("update mo_catalog.mo_indexes set name = %s where table_id = %d and name = %s",
						sqlquote.String(name), targetID, sqlquote.String(index.IndexName))
					if err = c.runSqlWithOptions(sql, executor.StatementOption{}.WithDisableLog()); err != nil {
						return err
					}
					index.IndexName = name
					changed = true
				}
				old, ok := surviving[key]
				if !ok {
					continue
				}
				if index.Visible != old.Visible {
					index.Visible = old.Visible
					changed = true
				}
				sourceVars, err := catalog.IndexParamsSessionVars(old.IndexAlgoParams)
				if err != nil {
					return err
				}
				targetVars, err := catalog.IndexParamsSessionVars(index.IndexAlgoParams)
				if err != nil {
					return err
				}
				if bytes.Equal(sourceVars, targetVars) {
					continue
				}
				params := make(map[string]string)
				if index.IndexAlgoParams != "" {
					params, err = catalog.IndexParamsStringToMap(index.IndexAlgoParams)
					if err != nil {
						return err
					}
				}
				index.IndexAlgoParams, err = catalog.IndexParamsMapToJsonStringWithSessionVars(params, sourceVars)
				if err != nil {
					return err
				}
				changed = true
				sql := fmt.Sprintf("update mo_catalog.mo_indexes set algo_params = %s where table_id = %d and name = %s and algo_table_type = %s",
					sqlquote.String(index.IndexAlgoParams), targetID, sqlquote.String(index.IndexName), sqlquote.String(index.IndexAlgoTableType))
				if err = c.runSqlWithOptions(sql, executor.StatementOption{}.WithDisableLog()); err != nil {
					return err
				}
			}
		}
	}
	if changed {
		if err = target.UpdateConstraint(c.proc.Ctx, constraint); err != nil {
			return err
		}
	}
	if len(surviving) == 0 {
		return nil
	}
	// Visibility is stored in mo_indexes; IndexDef.Visible alone is not the
	// authoritative value for indexes created before the current planner.
	invisible, err := c.invisibleIndexNames(sourceID, nil, NoAccountId)
	if err != nil {
		return err
	}
	targetNames := invisible[:0]
	for _, name := range invisible {
		if targetName, ok := survivingNames[sqlcompat.ToLower(name)]; ok {
			targetNames = append(targetNames, targetName)
		}
	}
	return c.setInvisibleIndexes(targetID, targetNames)
}

func (c *Compile) invisibleIndexNames(tableID uint64, snapshot *plan.Snapshot, account int32) ([]string, error) {
	var snapshotTS string
	if plan2.IsSnapshotValid(snapshot) {
		snapshotTS = snapshot.TS.DebugString()
	}
	return executor.ReadInvisibleIndexNames(tableID, snapshotTS, func(sql string) (executor.Result, error) {
		return c.runSqlWithResultAndOptions(sql, account, executor.StatementOption{}.WithDisableLog())
	})
}

func (c *Compile) setInvisibleIndexes(targetID uint64, names []string) error {
	for _, name := range names {
		sql := fmt.Sprintf("update mo_catalog.mo_indexes set is_visible = 0 where table_id = %d and name = %s", targetID, sqlquote.String(name))
		if err := c.runSqlWithOptions(sql, executor.StatementOption{}.WithDisableLog()); err != nil {
			return err
		}
	}
	return nil
}

// ResolveInvisibleIndexNames reads visibility in the same account and snapshot
// as the relation being rendered.
func ResolveInvisibleIndexNames(ctx context.Context, proc *process.Process, ref *plan.ObjectRef, snapshot *plan.Snapshot) ([]string, error) {
	txn := proc.GetTxnOperator()
	if txn == nil {
		return nil, moerr.NewInternalError(ctx, "missing transaction for index visibility")
	}
	if plan2.IsSnapshotValid(snapshot) && snapshot.TS.Less(txn.Txn().SnapshotTS) {
		txn = txn.CloneSnapshotOp(*snapshot.TS)
		if snapshot.Tenant != nil {
			ctx = defines.AttachAccountId(ctx, snapshot.Tenant.TenantID)
		}
	}
	if ref.PubInfo != nil {
		ctx = defines.AttachAccountId(ctx, uint32(ref.PubInfo.TenantId))
	}
	rt := moruntime.ServiceRuntime(proc.GetService())
	if rt == nil {
		return nil, moerr.NewInternalError(ctx, "missing service runtime for index visibility")
	}
	v, ok := rt.GetGlobalVariables(moruntime.InternalSQLExecutor)
	if !ok {
		return nil, moerr.NewInternalError(ctx, "missing internal SQL executor for index visibility")
	}
	return executor.ReadInvisibleIndexNames(uint64(ref.Obj), "", func(sql string) (executor.Result, error) {
		return v.(executor.SQLExecutor).Exec(ctx, sql, executor.Options{}.
			WithTxn(txn).WithDisableIncrStatement().
			WithStatementOption(executor.StatementOption{}.WithDisableLog()))
	})
}

// checkGeneratedDecimalValues returns the columns with differing values. The
// single aggregate scan has a bounded result and validates every selected
// column, even when another one has already been found to differ.
func (c *Compile) checkGeneratedDecimalValues(
	db, table string, def *plan.TableDef, names []string, allowHistoricalRange bool, storedOnly map[string]bool,
) (map[string]bool, error) {
	predicates, err := plan2.GeneratedDecimalChecks(c.proc.Ctx, def, names, allowHistoricalRange, storedOnly)
	if err != nil {
		return nil, err
	}
	sql := "SELECT " + strings.Repeat("COUNT(CASE WHEN FALSE THEN 1 END), ", len(names)-1) +
		"COUNT(CASE WHEN FALSE THEN 1 END) FROM " + sqlquote.QualifiedIdent(db, table)
	lower := int64(0)
	options := executor.StatementOption{}.WithLowerCaseTableNames(&lower).
		WithCatalogCheck(&executor.CatalogCheck{Columns: def.Cols, Predicates: predicates})
	result, err := c.runSqlWithResultAndOptions(sql, NoAccountId, options)
	if err != nil {
		c.proc.Error(c.proc.Ctx, "evaluate generated decimal assignments",
			zap.String("database", db), zap.String("table", table), zap.Strings("columns", names), zap.Error(err))
		return nil, err
	}
	defer result.Close()
	diff := make(map[string]bool)
	result.ReadRows(func(rows int, cols []*vector.Vector) bool {
		for i, col := range cols {
			for _, count := range executor.GetFixedRows[int64](col)[:rows] {
				if count != 0 {
					diff[names[i]] = true
				}
			}
		}
		return true
	})
	return diff, nil
}

func alterCopyTargetTableName(qry *plan.AlterTable) string {
	name := qry.GetTableDef().GetName()
	for _, action := range qry.GetActions() {
		if rename := action.GetAlterName(); rename != nil && rename.GetNewName() != "" {
			name = rename.GetNewName()
		}
	}
	return name
}

func (s *Scope) AlterTableCopy(c *Compile) (err error) {
	cleanup := newAlterCopyAutoIncrementCleanup(c)
	publicationStarted := false
	var copiedRows uint64
	copyCompleted := false
	defer func() {
		cleanup.finish(&err)
		// Publish only the final successful base-table copy, not internal DDL,
		// hidden-index or allocator writes. In particular, a failed temporary
		// alias publication or cleanup must not publish an affected-row count.
		if copyCompleted && err == nil {
			c.setAffectedRows(copiedRows)
		}
		if publicationStarted && (moerr.IsMoErrCode(err, moerr.ErrTxnNeedRetry) ||
			moerr.IsMoErrCode(err, moerr.ErrTxnNeedRetryWithDefChanged)) {
			// RC statement retry would repeat the copy while retaining the gate.
			err = moerr.NewTxnWriteConflictf(c.proc.Ctx, "ALTER COPY publication must restart: %v", err)
			return
		}
		// COPY derives its replacement schema and FK dependencies from the
		// original plan. A retry after advancing the snapshot must rebuild it.
		if moerr.IsMoErrCode(err, moerr.ErrTxnNeedRetry) {
			err = moerr.NewTxnNeedRetryWithDefChanged(c.proc.Ctx)
		}
	}()

	qry := s.Plan.GetDdl().GetAlterTable()
	dbName := qry.Database

	if dbName == "" {
		dbName = c.db
	}
	tblName := qry.GetTableDef().GetName()
	aliasName := tblName
	isTemp := qry.TableDef.IsTemporary
	if isTemp {
		tblName, err = resolveAlterTemporaryTable(c, dbName, qry.TableDef)
		if err != nil {
			return err
		}
		originalCtx := c.proc.Ctx
		c.proc.Ctx = attachAlterTemporaryTableSession(c)
		defer func() { c.proc.Ctx = originalCtx }()
	}
	dbSource, err := c.e.Database(c.proc.Ctx, dbName, c.proc.GetTxnOperator())
	if err != nil {
		return convertDBEOBToNoSuchTable(c.proc.Ctx, err, dbName, tblName)
	}

	accountId, err := defines.GetAccountId(c.proc.Ctx)
	if err != nil {
		return err
	}

	originRel, err := dbSource.Relation(c.proc.Ctx, tblName, nil)
	if err != nil {
		return err
	}

	oldId := originRel.GetTableID(c.proc.Ctx)
	if isTemp && oldId != qry.TableDef.TblId {
		return moerr.NewTxnNeedRetryWithDefChanged(c.proc.Ctx)
	}
	lineagePlan := alterDataBranchLineagePlan{}
	lineageSnapshotAdvanced := false
	lineageCloneTS := int64(0)
	lineageTxnOp := c.proc.GetTxnOperator()

	if queryPublicationDependencySource(dbName, tblName, qry.TableDef) {
		if err = c.lockQueryPublicationSource(dbSource, originRel.GetTableDef(c.proc.Ctx)); err != nil {
			return err
		}
	}

	if lineageTxnOp.Txn().IsPessimistic() {
		var retryErr error
		// 0. lock origin database metadata in catalog
		if err = lockMoDatabase(c, dbName, lock.LockMode_Shared); err != nil {
			return err
		}

		// 1. lock origin table metadata in catalog
		if err = lockMoTable(c, dbName, tblName, lock.LockMode_Exclusive); err != nil {
			if !moerr.IsMoErrCode(err, moerr.ErrTxnNeedRetry) &&
				!moerr.IsMoErrCode(err, moerr.ErrTxnNeedRetryWithDefChanged) {
				return err
			}
			// The changes recorded in the data dictionary table imply a change in the structure of the corresponding entity table,
			// therefore it is necessary to rebuild the logical plan and redirect err to ErrTxnNeedRetryWithDefChanged
			retryErr = moerr.NewTxnNeedRetryWithDefChanged(c.proc.Ctx)
		}

		// 2. lock origin table
		if err = lockTable(c.proc.Ctx, c.e, c.proc, originRel, dbName, true); err != nil {
			if !moerr.IsMoErrCode(err, moerr.ErrTxnNeedRetry) &&
				!moerr.IsMoErrCode(err, moerr.ErrTxnNeedRetryWithDefChanged) {
				c.proc.Error(c.proc.Ctx, "lock origin table for alter table",
					zap.String("databaseName", dbName),
					zap.String("origin tableName", qry.GetTableDef().Name),
					zap.Error(err))
				return err
			}
			retryErr = moerr.NewTxnNeedRetryWithDefChanged(c.proc.Ctx)
		}

		// Rebuild the stale parent plan before resolving its hidden relations.
		if retryErr != nil {
			return retryErr
		}

		if qry.TableDef.Indexes != nil {
			for _, indexdef := range qry.TableDef.Indexes {
				if indexdef.TableExist {
					err = lockIndexTable(
						c.proc.Ctx,
						dbSource,
						c.e,
						c.proc,
						indexdef.IndexTableName,
						true,
					)
					if err != nil {
						if !moerr.IsMoErrCode(err, moerr.ErrParseError) &&
							!moerr.IsMoErrCode(err, moerr.ErrTxnNeedRetry) &&
							!moerr.IsMoErrCode(err, moerr.ErrTxnNeedRetryWithDefChanged) {
							c.proc.Error(c.proc.Ctx, "lock index table for alter table",
								zap.String("databaseName", dbName),
								zap.String("origin tableName", qry.GetTableDef().Name),
								zap.String("index name", indexdef.IndexName),
								zap.String("index tableName", indexdef.IndexTableName),
								zap.Error(err))
							return err
						}
						retryErr = moerr.NewTxnNeedRetryWithDefChanged(c.proc.Ctx)
					}
				}
			}
		}

		if retryErr != nil {
			return retryErr
		}
		if !isTemp && shouldAdvanceAlterDataBranchLineageSnapshot(
			lineageTxnOp.Txn().IsPessimistic(), lineageTxnOp.Txn().IsRCIsolation(),
		) {
			// The source metadata lock excludes new current-source branch clones.
			// Under RC, advance the statement snapshot while holding it so a branch
			// that committed just before lock acquisition is visible to the lineage
			// probe below, even when lock acquisition itself did not wait.
			if lineageCloneTS, err = c.advanceAlterDataBranchLineageSnapshot(); err != nil {
				return err
			}
			lineageSnapshotAdvanced = true
		}
	}
	if lineageSnapshotAdvanced {
		// Re-resolve after the lock-held snapshot barrier so ordinary ALTER and
		// lineage ALTER both copy from the exact catalog view just validated.
		originRel, err = alterCopyCurrentSource(c.proc.Ctx, dbSource, qry.TableDef, oldId)
		if err != nil {
			return err
		}
	}

	// Recompute only after establishing that the normalized assignment
	// changes a materialized value in the locked source.
	repairOnly := len(c.generatedDecimalReconcile) > 0
	if repairOnly || slices.ContainsFunc(qry.TableDef.Cols, func(col *plan.ColDef) bool {
		return col.GetGeneratedCol() != nil
	}) {
		candidates, checkErr := plan2.GeneratedDecimalCandidates(c.proc.Ctx,
			originRel.GetTableDef(c.proc.Ctx), c.generatedDecimalReconcile)
		if checkErr != nil {
			return checkErr
		}
		preserved := plan2.AlterCopyPreservedGeneratedColumns(qry, nil)
		// An ordinary destination copies the materialized value without
		// evaluating or validating it against the former generation expression.
		for _, col := range qry.CopyTableDef.Cols {
			if col.GeneratedCol == nil {
				delete(preserved, col.Name)
			}
		}
		storedOnly := make(map[string]bool)
		candidates = slices.DeleteFunc(candidates, func(name string) bool {
			old := plan2.FindColumn(qry.TableDef.Cols, name)
			return old == nil || !preserved[qry.ChangeTblColIdMap[old.ColId].GetName()]
		})
		if !repairOnly {
			// A clone may have normalized the tree while retaining a historic
			// coefficient. Validate those preserved values on every manual COPY.
			for _, col := range qry.TableDef.Cols {
				if col.GeneratedCol != nil && types.T(col.Typ.Id).IsDecimal() &&
					preserved[qry.ChangeTblColIdMap[col.ColId].GetName()] && !slices.Contains(candidates, col.Name) {
					candidates = append(candidates, col.Name)
					storedOnly[col.Name] = true
				}
			}
		}
		if len(candidates) > 0 {
			diff, err := c.checkGeneratedDecimalValues(dbName, tblName, qry.TableDef, candidates, repairOnly, storedOnly)
			if err != nil {
				return err
			}
			if len(diff) > 0 && repairOnly {
				diff, err = c.checkGeneratedDecimalValues(dbName, tblName, qry.TableDef, candidates, false, nil)
				if err != nil {
					return err
				}
			}
			if len(diff) > 0 {
				if c.generatedDecimalRepairGuard != nil {
					if err := c.generatedDecimalRepairGuard(qry, diff); err != nil {
						return err
					}
				}
				if c.alterCopyReplanner == nil {
					return moerr.NewInternalError(c.proc.Ctx, "missing ALTER COPY planner for generated column repair")
				}
				replanned, err := c.alterCopyReplanner(c, diff)
				if err != nil {
					return err
				}
				s.Plan = replanned
				qry = replanned.GetDdl().GetAlterTable()
			} else if repairOnly {
				return nil
			}
		} else if repairOnly {
			return nil
		}
	}

	if isTemp {
		// Clone the selected logical plan after any replan, before resolving
		// the replacement's physical name or mutating its execution options.
		qry = proto.Clone(qry).(*plan.AlterTable)
	}

	if err = c.validateAlterEnumSetDomains(qry); err != nil {
		return err
	}

	// The source catalog name, table, and indexes stay locked through commit.
	// Replica CREATEs with FK endpoints can update other tables' metadata.
	lineageTxnOpts := lineageTxnOp.TxnOptions()
	explicit := isExplicitAlterTxn(lineageTxnOpts.GetByBegin(), lineageTxnOpts.GetAutocommit())
	txnHasWorkspaceHistory := explicit || c.getHaveDDL()
	independentCopy := lineageSnapshotAdvanced &&
		qry.TableDef.GetTableType() == catalog.SystemOrdinaryRel &&
		len(qry.TableDef.Fkeys) == 0 && len(qry.TableDef.RefChildTbls) == 0 && len(qry.CopyTableDef.Fkeys) == 0
	copyBeforePublication := independentCopy && !txnHasWorkspaceHistory

	// Normal user transactions use the cluster's transaction mode. Limit
	// shared admission to pessimistic RC user transactions so internal
	// pessimistic transactions in an optimistic cluster keep the write barrier.
	sharePublication := independentCopy && explicit && lineageTxnOpts.UserTxn() &&
		!qry.TableDef.IsTemporary && qry.TableDef.Partition == nil && qry.AlterPartition == nil

	if copyBeforePublication {
		lineagePlan, err = c.inspectAlterDataBranchLineage(oldId, qry.GetTableDef().GetLogicalId(), qry.GetTableDef().GetDbId(), false)
		if err != nil {
			return err
		}
		if err = validateAlterCopyLineageColumns(qry, lineagePlan); err != nil {
			return err
		}
	} else if sharePublication {
		if lineageCloneTS, err = c.lockLineagePublication(lock.LockMode_Shared, true); err != nil {
			return err
		}
		if originRel, err = alterCopyCurrentSource(c.proc.Ctx, dbSource, qry.TableDef, oldId); err != nil {
			return err
		}
		if lineagePlan, err = c.prepareSharedAlterCopyPublication(qry, accountId, oldId, originRel.GetDBID(c.proc.Ctx)); err != nil {
			return err
		}
	} else if !isTemp {
		if err = c.lockDataBranchLineageOwnerPublication(); err != nil {
			return err
		}
		if lineagePlan, err = c.prepareAlterCopyPublication(qry, oldId, qry.GetTableDef().GetDbId()); err != nil {
			return err
		}
	}
	if lineagePlan.enabled {
		if lineageSnapshotAdvanced {
			lineagePlan.cloneTS = lineageCloneTS
			lineagePlan.fixedCopyTS = shouldUseFixedAlterCopySnapshot(lineageSnapshotAdvanced, txnHasWorkspaceHistory)
		} else {
			lineagePlan.cloneTS = lineageTxnOp.SnapshotTS().PhysicalTime
		}
	}

	// Admit newly added plugins before entering the private CREATE/rebuild
	// paths, which deliberately exempt existing indexes from feature flags.
	if err := c.checkAlterCopyNewPluginIndexes(qry.TableDef, qry.CopyTableDef); err != nil {
		return err
	}

	// 3. Create the temporary replica; child references are transferred later.
	// The final COPY schema has the remapped CHECKs and any newly bound generated expressions.
	createTmpOpts := executor.StatementOption{}.
		WithInheritedTableDefault(plan2.AlterCopyTableDefault(qry.GetCopyTableDef())).
		WithInheritedEnumSetTypes(tree.InheritedEnumSetTypes(qry.GetCopyTableDef())).
		WithInheritedDefaults(tree.InheritedDefaults(qry.GetCopyTableDef())).
		WithInheritedChecks(tree.InheritedChecks(qry.GetCopyTableDef())).
		WithInheritedGenerated(tree.InheritedGeneratedForReplay(qry.GetCopyTableDef())).
		WithInheritedRawUniqueIndexes(plan2.AlterCopyRawUniqueIndexes(c.proc.Ctx, qry.TableDef, qry.CopyTableDef)).
		WithReplacementTable(originRel.GetTableIdentity()).
		WithSkipIndexTaskRegistration()
	originalCtx := c.proc.Ctx
	oldDef := originRel.GetTableDef(originalCtx)
	if queryPublicationDependencySource(dbName, tblName, oldDef) &&
		oldDef.TblId == qry.TableDef.TblId && oldDef.Version == qry.TableDef.Version {
		origins := queryPublicationCopyColumnOrigins(oldDef, qry.CopyTableDef, originRel.GetExtraInfo(), qry.ChangeTblColIdMap)
		// A snapshot from before this transaction's read timestamp cannot
		// contain columns born by the replacement that it will commit.
		birthAfter := lineageTxnOp.SnapshotTS().PhysicalTime
		c.proc.Ctx = api.WithCopyColumnOrigins(originalCtx, dbName, qry.CopyTableDef.Name, plan2.QueryPublicationLogicalID(oldDef), birthAfter, origins)
	}
	c.proc.Ctx = disttae.WithAlterCopyReplica(c.proc.Ctx, dbName, qry.CopyTableDef.Name, originRel.GetTableIdentity().LogicalID)
	result, err := c.runSqlWithResultAndOptionsInDatabase(qry.CreateTmpTableSql, NoAccountId, createTmpOpts, dbName)
	c.proc.Ctx = originalCtx
	if err != nil {
		c.proc.Error(c.proc.Ctx, "Create copy table for alter table",
			zap.String("databaseName", dbName),
			zap.String("origin tableName", qry.GetTableDef().Name),
			zap.String("copy tableName", qry.CopyTableDef.Name),
			zap.String("CreateTmpTableSql", qry.CreateTmpTableSql),
			zap.Error(err))
		return err
	}

	result.Close()

	//4. obtain relation for new tables
	copyTableName := qry.CopyTableDef.Name
	if isTemp {
		defer c.proc.GetSession().RemoveTempTable(dbName, qry.CopyTableDef.Name)
		copyTableName, err = resolveAlterTemporaryTable(c, dbName, qry.CopyTableDef)
		if err != nil {
			return err
		}
		qry.Options.TargetTableName = copyTableName
	}
	newRel, err := dbSource.Relation(c.proc.Ctx, copyTableName, nil)
	if err != nil {
		c.proc.Error(c.proc.Ctx, "obtain new relation for copy table for alter table",
			zap.String("databaseName", dbName),
			zap.String("origin tableName", qry.GetTableDef().Name),
			zap.String("copy table name", qry.CopyTableDef.Name),
			zap.Error(err))
		return err
	}

	if err = c.preserveAlterCopyIndexMetadata(qry.TableDef, qry.CopyTableDef, oldId, newRel); err != nil {
		return err
	}

	newTmpTableDef := newRel.CopyTableDef(c.proc.Ctx)

	// 6. copy the original table data to the temporary replica table
	alterCopyOpt, err := c.precheckAlterCopyPkDedup(dbName, tblName, qry)
	if err != nil {
		c.proc.Error(c.proc.Ctx, "precheck primary key for alter table copy",
			zap.String("databaseName", dbName),
			zap.String("origin tableName", qry.GetTableDef().Name),
			zap.String("copy tableName", qry.CopyTableDef.Name),
			zap.Error(err))
		return err
	}
	alterCopyOpt, err = alterCopyMasterOptions(c.proc.Ctx, alterCopyOpt, qry.TableDef, newTmpTableDef, originRel.GetTableDef)
	if err != nil {
		return err
	}
	sourceAutoCols := mapCloneAutoIncrColumns(qry.TableDef, qry.CopyTableDef, true)
	opt := executor.StatementOption{}.WithAlterTableCopy(dbName, alterCopyOpt, sourceAutoCols)
	locked, err := c.lockTableReplacement(oldId, newRel)
	if err != nil {
		return err
	}
	if locked {
		if opt.InternalInsertOptions() == nil {
			return moerr.NewInternalError(c.proc.Ctx, "missing ALTER COPY insert options")
		}
		opt.InternalInsertOptions().LockedCopyTarget = newRel.GetTableID(c.proc.Ctx)
	}
	insertTmpDataSQL := alterCopySQLAtLineageSnapshot(qry.InsertTmpDataSql, lineagePlan)
	copiedRows, err = func() (uint64, error) {
		// Enable pipeline flush only when PK dedup can be skipped or was proven safe
		// by the alter-copy precheck.
		if shouldEnableAlterCopyPipelineFlush(alterCopyOpt) {
			origCtx := c.proc.Ctx
			restoreCtx := origCtx
			if restoreCtx == nil {
				restoreCtx = c.proc.GetTopContext()
				if restoreCtx == nil {
					restoreCtx = context.Background()
				}
			}
			c.proc.Ctx = context.WithValue(restoreCtx, ioutil.PipelineFlushKey, true)
			defer func() { c.proc.Ctx = restoreCtx }()
		}
		if insertTmpDataSQL == "" {
			return 0, nil
		}
		res, err := c.runSqlWithResultAndOptions(insertTmpDataSQL, NoAccountId, opt)
		if err != nil {
			return 0, err
		}
		defer res.Close()
		return res.AffectedRows, nil
	}()
	if err != nil {
		c.proc.Error(c.proc.Ctx, "insert data to copy table for alter table",
			zap.String("databaseName", dbName),
			zap.String("origin tableName", qry.GetTableDef().Name),
			zap.String("copy tableName", qry.CopyTableDef.Name),
			zap.String("InsertTmpDataSql", insertTmpDataSQL),
			zap.Error(err))
		return err
	}
	// CHECK enforcement COPY publishes the source allocator's durable high-water
	// mark. Its AUTO_INCREMENT option is a minimum for that replacement. An
	// explicit reset on other COPY paths can abandon the prior reservation.
	if !checkEnforcementChanged(qry.TableDef, qry.CopyTableDef) {
		for _, action := range qry.Actions {
			if action.GetAlterAutoIncrement() != nil {
				sourceAutoCols = nil
				break
			}
		}
	}
	if err = c.reconcileAlterCopyAutoIncrement(
		dbName, qry.TableDef, sourceAutoCols, qry.CopyTableDef, newRel, cleanup,
	); err != nil {
		return err
	}

	//6. copy on writing unaffected index table
	if err = cloneUnaffectedIndexes(
		c, dbName, alterCopyOpt.GetSkipIndexesCopy(), newRel, qry.TableDef, nil,
	); err != nil {
		return err
	}

	if err = c.populateAlterCopyPartitionMasters(dbName, dbSource, newTmpTableDef); err != nil {
		return err
	}

	if copyBeforePublication {
		publicationStarted = true
		publicationTS, publicationErr := c.lockLineagePublication(lock.LockMode_Exclusive, true)
		if publicationErr != nil {
			return publicationErr
		}
		if _, err = alterCopyCurrentSource(c.proc.Ctx, dbSource, qry.TableDef, oldId); err != nil {
			return err
		}
		publicationPlan, publicationErr := c.prepareAlterCopyPublication(qry, oldId, qry.GetTableDef().GetDbId())
		if publicationErr != nil {
			return publicationErr
		}
		publicationPlan.cloneTS = lineageCloneTS
		if publicationPlan.preserveHistoricalSource {
			// The source and its indexes stayed locked throughout COPY. This
			// later boundary describes the same data and retains an edge for
			// a snapshot/PITR created while physical work was in progress.
			publicationPlan.cloneTS = publicationTS
		}
		lineagePlan = publicationPlan
	}

	if sharePublication {
		publicationStarted = true
	}
	var lockedSource *databranchutils.BranchReclaimNode
	var refreshed bool
	if publicationStarted && lineagePlan.enabled && lineagePlan.physicalSource != nil {
		refreshed, err = c.lockAlterCopyHistory(oldId, sharePublication)
		if err != nil {
			return err
		}
		lockedSource = lineagePlan.physicalSource
	} else if sharePublication {
		if _, err = c.advanceAlterDataBranchLineageSnapshot(); err != nil {
			return err
		}
		refreshed = true
	}
	if refreshed {
		// An incoming FK may have changed the source definition while
		// COPY held the data lock. Validate it at the publication snapshot.
		if _, err = alterCopyCurrentSource(c.proc.Ctx, dbSource, qry.TableDef, oldId); err != nil {
			return err
		}
	}

	newId := newRel.GetTableID(c.proc.Ctx)
	if !isTemp {
		if err = c.preserveAlterDataBranchLineage(
			lineagePlan, lockedSource, oldId, newId, dbName, tblName,
		); err != nil {
			return err
		}
	}

	if !isTemp && !plan2.IsFkBannedDatabase(qry.Database) {
		// Apply ALTER actions to the source rows first, then make those rows
		// follow the replacement relation. This preserves catalog-only forward
		// references and avoids exposing a half-renamed self reference.
		for _, sql := range qry.UpdateFkSqls {
			if err = c.runSql(sql); err != nil {
				return err
			}
		}
		prepareFkSqls, _ := plan2.GetSqlForTransferAlterCopyFk(
			qry.Database,
			qry.TableDef.Name,
			qry.CopyTableDef.Name,
		)
		for _, sql := range prepareFkSqls {
			if err = c.runSql(sql); err != nil {
				return err
			}
		}
	}

	// get and update the change mapping information of table colIds
	if err = updateNewTableColId(c, newRel, qry.ChangeTblColIdMap); err != nil {
		c.proc.Error(c.proc.Ctx, "get and update the change mapping information of table colIds for alter table",
			zap.String("origin tableName", qry.GetTableDef().Name),
			zap.String("copy table name", qry.CopyTableDef.Name),
			zap.Error(err))
		return err
	}

	if err := c.updateQueryPublicationDependencies(dbName, tblName, originRel.GetTableDef(c.proc.Ctx), newRel.GetTableDef(c.proc.Ctx), qry.ChangeTblColIdMap, false); err != nil {
		return err
	}

	// 7. drop original table.
	// ISCP: That will also drop ISCP related jobs and pitr of the original table.
	dropSql := "drop table " + sqlquote.QualifiedIdent(dbName, tblName)
	if isTemp {
		dropSql = "drop temporary table " + sqlquote.QualifiedIdent(dbName, aliasName)
	}
	// COPY's private drop retains table-level publications. A replacement
	// with an already published successor only retires the old lineage row.
	dropOpts := executor.StatementOption{}.WithIgnoreForeignKey().WithIgnorePublish().
		WithReplacementTable(originRel.GetTableIdentity())
	if lineagePlan.scopedReplacement {
		dropOpts = dropOpts.WithAlterCopyLineageReplacement()
	}
	err = c.runSqlWithOptions(dropSql, dropOpts)
	if isTemp {
		// Internal DROP unregisters the source alias. It is still the public
		// name of the replacement, and must survive rollback or a failed COPY.
		c.proc.GetSession().AddTempTable(dbName, aliasName, tblName)
	}
	if err != nil {
		c.proc.Error(c.proc.Ctx, "drop original table for alter table",
			zap.String("databaseName", dbName),
			zap.String("origin tableName", qry.GetTableDef().Name),
			zap.String("copy tableName", qry.CopyTableDef.Name),
			zap.Error(err))
		return err
	}

	//-------------------------------------------------------------------------
	// Publish the replica under the source table's name and owner.
	err = newRel.RenameAsReplacement(c.proc.Ctx, originRel)
	if err != nil {
		c.proc.Error(c.proc.Ctx, "Rename copy tableName to origin tableName in for alter table",
			zap.String("origin tableName", qry.GetTableDef().Name),
			zap.String("copy table name", qry.CopyTableDef.Name),
			zap.Error(err))
		return err
	}

	if !isTemp && !plan2.IsFkBannedDatabase(qry.Database) {
		_, finalizeFkSqls := plan2.GetSqlForTransferAlterCopyFk(
			qry.Database,
			qry.TableDef.Name,
			qry.CopyTableDef.Name,
		)
		for _, sql := range finalizeFkSqls {
			if err = c.runSql(sql); err != nil {
				return err
			}
		}
	}

	// A COPY replacement first takes the source name so the drop and lineage
	// transfer remain atomic. Apply RENAME TO only after that publication. The
	// rename is transaction-owned, so a collision or any later failure restores
	// the original source relation during rollback.
	finalAlias := alterCopyTargetTableName(qry)
	finalTableName := finalAlias
	if isTemp {
		finalTableName, err = alterTemporaryRenameTarget(c, dbName, aliasName, tblName, finalAlias)
		if err != nil {
			return err
		}
	}
	if finalTableName != tblName {
		databaseID := newRel.GetDBID(c.proc.Ctx)
		req := api.NewRenameTableReq(databaseID, newRel.GetTableID(c.proc.Ctx), tblName, finalTableName)
		if err = newRel.AlterTable(c.proc.Ctx, nil, []*api.AlterTableReq{req}); err != nil {
			return err
		}
		if !isTemp && !plan2.IsFkBannedDatabase(qry.Database) {
			for _, sql := range plan2.GetSqlForRenameTable(qry.Database, tblName, finalTableName) {
				if err = c.runSql(sql); err != nil {
					return err
				}
			}
		}
		if err = iscp.RenameSrcTable(c.proc.Ctx, c.proc.GetService(), c.proc.GetTxnOperator(),
			databaseID, newRel.GetTableID(c.proc.Ctx), tblName, finalTableName); err != nil {
			return err
		}
		if err = idxcron.RenameSrcTable(c.proc.Ctx, c.proc.GetService(), c.proc.GetTxnOperator(),
			databaseID, newRel.GetTableID(c.proc.Ctx), tblName, finalTableName); err != nil {
			return err
		}
	}

	// RenameAsReplacement updates only the logical replacement relation. COPY
	// also creates partition relations under the temporary UUID name, so move
	// their physical names and catalog metadata in this same transaction. This
	// runs for ordinary partitioned COPY as well as COPY with RENAME TO.
	if ps := c.proc.GetPartitionService(); ps.Enabled() && features.IsPartitioned(qry.TableDef.FeatureFlag) {
		if err = ps.Rename(
			c.proc.Ctx,
			newRel.GetTableID(c.proc.Ctx),
			qry.CopyTableDef.Name,
			finalTableName,
			c.proc.GetTxnOperator(),
		); err != nil {
			return err
		}
	}

	newTableDef := newRel.CopyTableDef(c.proc.Ctx)
	//--------------------------------------------------------------------------------------------------------------
	{
		// 9. invoke reindex for the new table, if it contains ivf index.
		multiTableIndexes := make(map[string]*MultiTableIndex)
		unaffectedIndexProcessed := make(map[string]bool)
		extra := newRel.GetExtraInfo()
		id := newRel.GetTableID(c.proc.Ctx)

		// cctx for the idxcron re-registration arm below — lazy-init,
		// reused across loop iterations.
		pluginCtx := newPluginCompileCtx(s, c, id, extra, dbSource, qry.Database, newTableDef, nil)
		for _, indexDef := range newTableDef.Indexes {

			// The planner carries affected index names for all index algorithms.
			// Unaffected plugin indexes were cloned; affected ones need rebuilding.

			if !indexDef.Unique && indexplugin.IsPluginAlgo(indexDef.IndexAlgo) {
				// vector (ivf/hnsw/cagra/ivfpq) or fulltext index

				if alterCopyOpt.GetSkipIndexesCopy()[indexDef.IndexName] {
					// column not affected means index already cloned in cloneUnaffectedIndexes()

					if unaffectedIndexProcessed[indexDef.IndexName] {
						// unaffectedIndex already processed.
						continue
					}

					{
						// ISCP
						valid, err := checkValidIndexCdc(newTableDef, indexDef.IndexName)
						if err != nil {
							return err
						}

						if valid {
							// index table may not be fully sync'd with source table via ISCP during alter table
							// clone index table (with ISCP) may not be a complete clone
							// so register ISCP job with startFromNow = false
							sinker_type := getSinkerTypeFromAlgo(indexDef.IndexAlgo)
							err = pluginCtx.CreateIndexCdcTask(dbName, newTableDef.Name, newTableDef.TblId, indexDef.IndexName, sinker_type, false, "", newTableDef)
							if err != nil {
								return err
							}

							logutil.Infof("ISCP register unaffected index db=%s, table=%s, index=%s", dbName, newTableDef.Name, indexDef.IndexName)
						}
					}

					{
						// idxcron — register the algorithm's scheduled
						// maintenance task via the plugin. Plugins
						// without IdxcronAction (HNSW / CAGRA / IVF-PQ
						// today) are skipped.
						if p, ok := indexplugin.Get(indexDef.IndexAlgo); ok {
							d := p.Catalog().SyncDescriptor()
							if d.IdxcronAction != "" {
								metadata, err := p.Compile().IdxcronMetadata(pluginCtx)
								if err != nil {
									return err
								}
								if err = idxcron.RegisterUpdate(c.proc.Ctx,
									c.proc.GetService(),
									c.proc.GetTxnOperator(),
									id,
									dbName,
									newTableDef.Name,
									indexDef.IndexName,
									d.IdxcronAction,
									string(metadata)); err != nil {
									return err
								}
							}
						}
					}

					unaffectedIndexProcessed[indexDef.IndexName] = true

					continue
				}

			} else {
				// ignore regular/master/unique index
				continue
			}

			// Only affected vector (ivf/hnsw/cagra/ivfpq) or fulltext
			// indexes reach here. All are plugin-registered today, so
			// aggregate into multiTableIndexes; the loop below
			// dispatches each through its plugin's HandleCreateIndex.
			if indexplugin.IsPluginAlgo(indexDef.IndexAlgo) {
				if _, ok := multiTableIndexes[indexDef.IndexName]; !ok {
					multiTableIndexes[indexDef.IndexName] = &MultiTableIndex{
						IndexAlgo: catalog.ToLower(indexDef.IndexAlgo),
						IndexDefs: make(map[string]*plan.IndexDef),
					}
				}

				ty := catalog.ToLower(indexDef.IndexAlgoTableType)
				multiTableIndexes[indexDef.IndexName].IndexDefs[ty] = indexDef
			}
		}
		// cctx is loop-invariant — hoist to avoid per-index allocs.
		for _, multiTableIndex := range multiTableIndexes {

			if p, ok := indexplugin.Get(multiTableIndex.IndexAlgo); ok {
				err = p.Compile().HandleCreateIndex(pluginCtx, multiTableIndex.IndexDefs)
			}
			if err != nil {
				c.proc.Error(c.proc.Ctx, "invoke reindex for the new table for alter table",
					zap.String("origin tableName", qry.GetTableDef().Name),
					zap.String("copy table name", qry.CopyTableDef.Name),
					zap.String("indexAlgo", multiTableIndex.IndexAlgo),
					zap.Error(err))
				return err
			}
		}
	}

	if len(qry.CopyTableDef.RefChildTbls) > 0 {
		// Restore the original table's foreign key child table ids to the copy table definition
		if err = restoreNewTableRefChildTbls(c, newRel, qry.CopyTableDef.RefChildTbls); err != nil {
			c.proc.Error(c.proc.Ctx, "Restore original table's foreign key child table ids to copyTable definition for alter table",
				zap.String("origin tableName", qry.GetTableDef().Name),
				zap.String("copy table name", qry.CopyTableDef.Name),
				zap.Error(err))
			return err
		}

		// update foreign key child table references to the current table
		for _, tblId := range qry.CopyTableDef.RefChildTbls {
			err = updateTableForeignKeyColId(
				c, qry.ChangeTblColIdMap, tblId,
				originRel.GetTableID(c.proc.Ctx),
				newRel.GetTableID(c.proc.Ctx),
			)
			if err != nil {
				c.proc.Error(c.proc.Ctx, "update foreign key child table references to the current table for alter table",
					zap.String("origin tableName", qry.GetTableDef().Name),
					zap.String("copy table name", qry.CopyTableDef.Name),
					zap.Error(err))
				return err
			}
		}
	}

	// CREATE installs the replacement's outgoing constraints using physical
	// column IDs. Reconcile each parent once, including parents introduced
	// by this ALTER. The catalog transfer above preserves user action rules.
	parents := make(map[uint64]bool, len(newTableDef.Fkeys))
	for _, fkey := range newTableDef.Fkeys {
		if fkey.ForeignTbl == 0 || parents[fkey.ForeignTbl] {
			continue
		}
		parents[fkey.ForeignTbl] = true
		if err = notifyParentTableFkTableIdChange(c, fkey, oldId, newId); err != nil {
			c.proc.Error(c.proc.Ctx, "notify parent table foreign key TableId Change for alter table",
				zap.String("origin tableName", qry.GetTableDef().Name),
				zap.String("copy table name", qry.CopyTableDef.Name),
				zap.Error(err))
			return err
		}
	}

	// update merge settings in mo_catalog.mo_merge_settings
	updateSql := fmt.Sprintf(updateMoMergeSettings, newId, accountId, oldId)
	err = c.runSqlWithSystemTenant(updateSql)
	if err != nil {
		c.proc.Error(c.proc.Ctx, "update mo_catalog.mo_merge_settings for alter table",
			zap.String("origin tableName", qry.GetTableDef().Name),
			zap.String("copy table name", qry.CopyTableDef.Name),
			zap.Uint64("origin table id", oldId),
			zap.Uint64("copy table id", newId),
			zap.Error(err))
		return err
	}
	if isTemp && finalAlias != aliasName {
		cleanup.publishTempRename = func() error {
			return renameTemporaryTableAlias(c, dbName, aliasName, finalAlias, finalTableName)
		}
	}
	copyCompleted = true
	return nil
}

// checkEnforcementChanged identifies a CHECK-enforcement replacement whose
// allocator high-water mark must remain durable across the COPY boundary.
func checkEnforcementChanged(source, replacement *plan.TableDef) bool {
	if source == nil || replacement == nil {
		return false
	}
	for _, check := range source.Checks {
		if check != nil && source.CheckEnforced(check.Name) != replacement.CheckEnforced(check.Name) {
			return true
		}
	}
	return false
}

// reconcileAlterCopyAutoIncrement publishes allocator state for the temporary
// table only after copied rows are visible in the ALTER transaction. Retained
// source columns are matched by stable planner column ID, never by position or
// a reused name.
func (c *Compile) reconcileAlterCopyAutoIncrement(
	dbName string,
	source *plan.TableDef,
	sourceNames map[int32]string,
	copyDef *plan.TableDef,
	newRel engine.Relation,
	cleanup *alterCopyAutoIncrementCleanup,
) error {
	if err := c.proc.Ctx.Err(); err != nil {
		return err
	}
	autoCols := incrservice.GetUserAutoColumnFromDef(copyDef)
	if len(autoCols) == 0 {
		return nil
	}
	if !engine.TxnSupportsAutoIncrEpochFence(c.proc.GetTxnOperator()) {
		return moerr.NewNotSupported(
			c.proc.Ctx,
			"AUTO_INCREMENT allocator reset requires epoch fencing on every TN service",
		)
	}

	svc := incrservice.GetAutoIncrementService(c.proc.GetService())
	sourceOffsets := make(map[string]uint64)
	preserveDurable := checkEnforcementChanged(source, copyDef)
	if len(sourceNames) > 0 {
		sql := fmt.Sprintf(
			"select col_index, offset from mo_catalog.mo_increment_columns where table_id = %d",
			source.TblId,
		)
		result, err := c.runSqlWithResultAndOptions(
			sql,
			NoAccountId,
			executor.StatementOption{}.WithDisableLog(),
		)
		if err != nil {
			result.Close()
			return err
		}
		func() {
			defer result.Close()
			result.ReadRows(func(rows int, cols []*vector.Vector) bool {
				colIndexes := vector.MustFixedColWithTypeCheck[int32](cols[0])
				offsets := vector.MustFixedColWithTypeCheck[uint64](cols[1])
				for i := 0; i < rows; i++ {
					if name, ok := sourceNames[colIndexes[i]]; ok {
						offset := offsets[i]
						if !preserveDurable {
							offset = incrservice.AlterCopyOffset(svc, source.TblId, source.AutoIncrEpoch, colIndexes[i], offset, c.proc.GetTxnOperator())
						}
						sourceOffsets[name] = offset
					}
				}
				return true
			})
		}()
	}

	tableID := newRel.GetTableID(c.proc.Ctx)
	updates := make([]incrservice.AutoColumnOffset, 0, len(autoCols))
	batchOffsets := incrservice.SupportsBatch(svc)
	for _, col := range autoCols {
		if err := c.proc.Ctx.Err(); err != nil {
			return err
		}
		name := sqlcompat.ToLower(col.ColName)
		effectiveOffset, err := c.getAlterAutoIncrementOffset(dbName, copyDef.Name, col.ColName,
			max(copyDef.AutoIncrOffset, sourceOffsets[name]))
		if err != nil {
			return err
		}
		if err := incrservice.ValidateAutoColumnOffset(
			c.proc.Ctx,
			types.T(copyDef.Cols[col.ColIndex].Typ.Id),
			effectiveOffset,
		); err != nil {
			return err
		}
		update := incrservice.AutoColumnOffset{ColName: col.ColName, Offset: effectiveOffset}
		if batchOffsets {
			updates = append(updates, update)
		} else {
			if err := incrservice.SetOffsets(c.proc.Ctx, svc, tableID, []incrservice.AutoColumnOffset{update}, c.proc.GetTxnOperator()); err != nil {
				return err
			}
			cleanup.track(tableID)
		}
	}
	if batchOffsets {
		if err := incrservice.SetOffsets(c.proc.Ctx, svc, tableID, updates, c.proc.GetTxnOperator()); err != nil {
			return err
		}
		cleanup.track(tableID)
	}
	return nil
}

func stripPartitionAlterInplaceRenames(
	options []tree.AlterTableOption,
) (remaining []tree.AlterTableOption, hasExecutable bool) {
	remaining = make([]tree.AlterTableOption, 0, len(options))
	for _, opt := range options {
		switch opt.(type) {
		case *tree.AlterOptionTableName:
			continue
		case *tree.AlterOptionAlgorithm, *tree.AlterOptionLock:
			remaining = append(remaining, opt)
		default:
			remaining = append(remaining, opt)
			hasExecutable = true
		}
	}
	return remaining, hasExecutable
}

func (s *Scope) AlterTable(c *Compile) (err error) {
	if s.ScopeAnalyzer == nil {
		s.ScopeAnalyzer = NewScopeAnalyzer()
	}
	s.ScopeAnalyzer.Start()
	defer s.ScopeAnalyzer.Stop()
	cleanup := newAlterCopyAutoIncrementCleanup(c)
	defer cleanup.finish(&err)

	qry := s.Plan.GetDdl().GetAlterTable()

	// Check if target table is a CCPR shared table (from publication)
	if c.shouldBlockCCPRReadOnly(qry.TableDef) {
		if len(c.generatedDecimalReconcile) > 0 {
			c.proc.Warn(c.proc.Ctx, "skip generated decimal repair on CCPR table",
				zap.String("database", qry.Database), zap.String("table", qry.TableDef.Name))
			return nil
		}
		return moerr.NewCCPRReadOnly(c.proc.Ctx)
	}
	ps := c.proc.GetPartitionService()
	if !ps.Enabled() ||
		!features.IsPartitioned(qry.TableDef.FeatureFlag) {
		return s.doAlterTable(c, cleanup)
	}

	if qry.AlterPartition == nil {
		switch qry.AlgorithmType {
		case plan.AlterTable_COPY:
			return s.doAlterTable(c, cleanup)
		default:
			// alter primary table
			if err := s.doAlterTable(c, cleanup); err != nil {
				return err
			}

			var renameActions []*plan.AlterTableName
			for _, ac := range qry.Actions {
				if ac == nil {
					continue
				}
				if value, ok := ac.Action.(*plan.AlterTable_Action_AlterName); ok && value.AlterName != nil {
					renameActions = append(renameActions, value.AlterName)
				}
			}
			applyPartitionRenames := func() error {
				for _, rn := range renameActions {
					if err := ps.Rename(
						c.proc.Ctx,
						qry.TableDef.TblId,
						rn.OldName,
						rn.NewName,
						c.proc.GetTxnOperator(),
					); err != nil {
						return err
					}
				}
				return nil
			}

			// alter all partition tables
			if qry.RawSQL == "" {
				if len(renameActions) > 0 {
					return applyPartitionRenames()
				}

				panic("missing RawSQL for alter partition tables")
			}

			st, err := parsers.ParseOne(
				c.proc.Ctx,
				dialect.MYSQL,
				qry.RawSQL,
				c.getLower(),
			)
			if err != nil {
				return err
			}
			stmt, ok := st.(*tree.AlterTable)
			if !ok {
				return moerr.NewInternalError(c.proc.Ctx, "invalid alter table statement for partition replay")
			}
			table := stmt.Table
			stmt.PartitionOption = nil
			remainingOpts, hasExecutable := stripPartitionAlterInplaceRenames(stmt.Options)
			if hasExecutable {
				stmt.Options = remainingOpts
				metadata, err := ps.GetPartitionMetadata(
					c.proc.Ctx,
					qry.TableDef.TblId,
					c.proc.Base.TxnOperator,
				)
				if err != nil {
					return err
				}
				for _, p := range metadata.Partitions {
					stmt.Table = tree.NewTableName(
						tree.Identifier(p.PartitionTableName),
						table.ObjectNamePrefix,
						table.AtTsExpr,
					)
					sql := tree.StringWithOpts(
						stmt,
						dialect.MYSQL,
						tree.WithQuoteIdentifier(),
						tree.WithSingleQuoteString(),
					)
					if err := c.runSql(sql); err != nil {
						return err
					}
				}
			}
			return applyPartitionRenames()
		}
	}
	// Partition metadata changes bypass doAlterTable. TRUNCATE only replaces
	// physical storage and does not redeclare the logical column domains.
	if qry.AlterPartition.AlterType != plan.AlterPartitionType_TruncatePartitionTables {
		if err := c.validateAlterEnumSetDomains(qry); err != nil {
			return err
		}
	}

	switch qry.AlterPartition.AlterType {
	case plan.AlterPartitionType_AddPartitionTables:
		stmt, err := parsers.ParseOneWithSQLMode(c.proc.Ctx, dialect.MYSQL, qry.RawSQL, c.getLower(), "PIPES_AS_CONCAT")
		if err != nil {
			return err
		}
		defer stmt.Free()
		alter, ok := stmt.(*tree.AlterTable)
		if !ok {
			return moerr.NewInternalError(c.proc.Ctx, "invalid ADD PARTITION statement")
		}
		add, ok := alter.PartitionOption.(*tree.AlterPartitionAddPartitionClause)
		if !ok || len(add.Partitions) != len(qry.AlterPartition.PartitionDefs) {
			return moerr.NewInternalError(c.proc.Ctx, "ADD PARTITION definitions do not match the plan")
		}
		return ps.AddPartitions(
			c.proc.Ctx,
			qry.TableDef.TblId,
			add.Partitions,
			qry.AlterPartition.PartitionDefs,
			c.proc.GetTxnOperator(),
		)
	case plan.AlterPartitionType_DropPartitionTables:
		stmt, _ := parsers.ParseOne(
			c.proc.Ctx,
			dialect.MYSQL,
			qry.RawSQL,
			c.getLower(),
		)

		names := stmt.(*tree.AlterTable).PartitionOption.(*tree.AlterPartitionDropPartitionClause).PartitionNames
		partitions := make([]string, 0, len(names))
		for _, p := range names {
			partitions = append(partitions, p.String())
		}

		return ps.DropPartitions(
			c.proc.Ctx,
			qry.TableDef.TblId,
			partitions,
			c.proc.GetTxnOperator(),
		)
	case plan.AlterPartitionType_TruncatePartitionTables:
		stmt, err := parsers.ParseOneWithSQLMode(c.proc.Ctx, dialect.MYSQL, qry.RawSQL, c.getLower(), "PIPES_AS_CONCAT")
		if err != nil {
			return err
		}
		defer stmt.Free()
		alter, ok := stmt.(*tree.AlterTable)
		if !ok {
			return moerr.NewInternalError(c.proc.Ctx, "invalid TRUNCATE PARTITION statement")
		}
		truncate, ok := alter.PartitionOption.(*tree.AlterPartitionTruncatePartitionClause)
		if !ok || (!truncate.OnAllPartitions && len(truncate.PartitionNames) == 0) {
			return moerr.NewInternalError(c.proc.Ctx, "invalid TRUNCATE PARTITION targets")
		}
		partitions := make([]string, 0, len(truncate.PartitionNames))
		for _, p := range truncate.PartitionNames {
			partitions = append(partitions, p.String())
		}

		return ps.TruncatePartitions(
			c.proc.Ctx,
			qry.TableDef.TblId,
			partitions,
			c.proc.GetTxnOperator(),
		)
	case plan.AlterPartitionType_RedefinePartitionTables:
		txn := c.proc.GetTxnOperator()
		if !c.disableLock && txn.Txn().IsPessimistic() {
			if err := c.lockPartitionRedefinition(qry); err != nil {
				if moerr.IsMoErrCode(err, moerr.ErrTxnNeedRetry) {
					// A concurrent redefine can change both the source ID and
					// the partition count used to build RawSQL.
					return moerr.NewTxnNeedRetryWithDefChanged(c.proc.Ctx)
				}
				return err
			}
		}
		stmt, err := parsers.ParseOne(
			c.proc.Ctx,
			dialect.MYSQL,
			qry.RawSQL,
			c.getLower(),
		)
		if err != nil {
			return err
		}
		defer stmt.Free()
		newOptions := stmt.(*tree.AlterTable).PartitionOption.(*tree.AlterPartitionRedefinePartitionClause).PartitionOption

		return ps.Redefine(
			c.proc.Ctx,
			qry.TableDef.TblId,
			newOptions,
			txn,
		)
	}
	return moerr.NewInternalError(c.proc.Ctx, "unsupported alter partition type")
}

func (c *Compile) lockPartitionRedefinition(qry *plan.AlterTable) error {
	// Match ALTER COPY's database, catalog table, then source table order.
	if err := lockMoDatabase(c, qry.Database, lock.LockMode_Shared); err != nil {
		return err
	}
	if err := lockMoTable(c, qry.Database, qry.TableDef.Name, lock.LockMode_Exclusive); err != nil {
		return err
	}
	_, _, source, err := c.e.GetRelationById(c.proc.Ctx, c.proc.GetTxnOperator(), qry.TableDef.TblId)
	if err != nil {
		return err
	}
	return lockTable(c.proc.Ctx, c.e, c.proc, source, qry.Database, true)
}

func (s *Scope) doAlterTable(c *Compile, cleanup *alterCopyAutoIncrementCleanup) error {
	qry := s.Plan.GetDdl().GetAlterTable()

	var err error
	if qry.AlgorithmType == plan.AlterTable_COPY {
		// COPY ALTER transfers mo_foreign_keys around the source-table drop,
		// so its catalog statements are executed inside AlterTableCopy.
		return s.AlterTableCopy(c)
	} else {
		err = s.alterTableInplace(c, cleanup)
	}
	if err != nil {
		return err
	}

	// The planner omits temporary-table FK mutations, but retains
	// table-ID-scoped index metadata updates in this shared list.
	for _, sql := range qry.UpdateFkSqls {
		if err = c.runSql(sql); err != nil {
			return err
		}
	}
	return err
}

func (s *Scope) RenameTable(c *Compile) (err error) {
	if s.ScopeAnalyzer == nil {
		s.ScopeAnalyzer = NewScopeAnalyzer()
	}
	s.ScopeAnalyzer.Start()
	defer s.ScopeAnalyzer.Stop()

	qry := s.Plan.GetDdl().GetRenameTable()
	for _, alterTable := range qry.AlterTables {
		plan := &plan.Plan{
			Plan: &plan.Plan_Ddl{
				Ddl: &plan.DataDefinition{
					DdlType: plan.DataDefinition_ALTER_TABLE,
					Definition: &plan.DataDefinition_AlterTable{
						AlterTable: alterTable,
					},
				},
			},
		}
		subScope := newScope(AlterTable).withPlan(plan)
		defer subScope.release()
		err = subScope.AlterTable(c)
		if err != nil {
			return err
		}
	}
	return nil
}

// updateTableForeignKeyColId update foreign key colid of child table references
func updateTableForeignKeyColId(
	c *Compile,
	changeColDefMap map[uint64]*plan.ColDef,
	childTblId uint64,
	oldParentTblId uint64,
	newParentTblId uint64,
) error {
	var childRel engine.Relation
	var err error
	if childTblId == 0 {
		//fk self refer does not update
		return nil
	} else {
		_, _, childRel, err = c.e.GetRelationById(c.proc.Ctx, c.proc.GetTxnOperator(), childTblId)
		if err != nil {
			return err
		}
	}
	oldCt, err := GetConstraintDef(c.proc.Ctx, childRel)
	if err != nil {
		return err
	}
	for _, ct := range oldCt.Cts {
		if def, ok1 := ct.(*engine.ForeignKeyDef); ok1 {
			for i := 0; i < len(def.Fkeys); i++ {
				fkey := def.Fkeys[i]
				if fkey.ForeignTbl == oldParentTblId {
					for j := 0; j < len(fkey.ForeignCols); j++ {
						if newColDef, ok2 := changeColDefMap[fkey.ForeignCols[j]]; ok2 {
							fkey.ForeignCols[j] = newColDef.ColId
						}
					}
					fkey.ForeignTbl = newParentTblId
				}
			}
		}
	}
	return childRel.UpdateConstraint(c.proc.Ctx, oldCt)
}

func updateNewTableColId(c *Compile, copyRel engine.Relation, changeColDefMap map[uint64]*plan.ColDef) error {
	tableDefs, err := copyRel.TableDefs(c.proc.Ctx)
	if err != nil {
		return err
	}
	for _, def := range tableDefs {
		if attr, ok := def.(*engine.AttributeDef); ok {
			for _, colDef := range changeColDefMap {
				if colDef.GetOriginCaseName() == attr.Attr.Name {
					colDef.ColId = attr.Attr.ID
					break
				}
			}
		}
	}
	return nil
}

// restoreNewTableRefChildTbls Restore the original table's foreign key child table ids to the copy table definition
func restoreNewTableRefChildTbls(c *Compile, copyRel engine.Relation, refChildTbls []uint64) error {
	oldCt, err := GetConstraintDef(c.proc.Ctx, copyRel)
	if err != nil {
		return err
	}
	addRefChildTableIDs(oldCt, refChildTbls)
	return copyRel.UpdateConstraint(c.proc.Ctx, oldCt)
}

// notifyParentTableFkTableIdChange Notify the parent table of changes in the tableid of the foreign key table
func reconcileParentRefChildTableID(
	constraintDef *engine.ConstraintDef,
	oldTableID uint64,
	newTableID uint64,
) {
	reconcileRefChildTableID(constraintDef, oldTableID, newTableID)
}

func notifyParentTableFkTableIdChange(
	c *Compile,
	fkey *plan.ForeignKeyDef,
	oldTableID uint64,
	newTableID uint64,
) error {
	foreignTblId := fkey.ForeignTbl
	if foreignTblId == 0 {
		// Self-referencing foreign keys use 0 as the parent-table sentinel.
		// The ALTER copy is already carrying that constraint on newRel, and
		// there is no separate parent relation to update.
		return nil
	}
	_, _, fatherRelation, err := c.e.GetRelationById(c.proc.Ctx, c.proc.GetTxnOperator(), foreignTblId)
	if err != nil {
		return err
	}
	oldCt, err := GetConstraintDef(c.proc.Ctx, fatherRelation)
	if err != nil {
		return err
	}
	reconcileParentRefChildTableID(oldCt, oldTableID, newTableID)
	return fatherRelation.UpdateConstraint(c.proc.Ctx, oldCt)
}

// Partitioned DML routes the base rows into their physical relations. Populate
// the matching hidden MASTER tables there, after the rows are visible in this txn.
func (c *Compile) populateAlterCopyPartitionMasters(dbName string, db engine.Database, replica *plan.TableDef) error {
	if !features.IsPartitioned(replica.FeatureFlag) || !slices.ContainsFunc(replica.Indexes, func(index *plan.IndexDef) bool {
		return catalog.IsMasterIndexAlgo(index.IndexAlgo)
	}) {
		return nil
	}
	ctx := c.proc.Ctx
	metadata, err := c.proc.GetPartitionService().GetPartitionMetadata(ctx, replica.TblId, c.proc.GetTxnOperator())
	if err != nil {
		return err
	}
	if len(metadata.Partitions) == 0 {
		return moerr.NewInternalErrorf(ctx, "ALTER COPY found no partitions for MASTER index backfill on %q", replica.Name)
	}
	for _, part := range metadata.Partitions {
		rel, err := db.Relation(ctx, part.PartitionTableName, nil)
		if err != nil {
			return err
		}
		physical := rel.GetTableDef(ctx)
		for _, master := range replica.Indexes {
			if !catalog.IsMasterIndexAlgo(master.IndexAlgo) {
				continue
			}
			i := slices.IndexFunc(physical.GetIndexes(), func(index *plan.IndexDef) bool {
				return index.IndexName == master.IndexName && index.TableExist && catalog.IsMasterIndexAlgo(index.IndexAlgo)
			})
			if i < 0 || !slices.Equal(physical.Indexes[i].Parts, master.Parts) || !masterIndexSeqnumsMatch(master, replica, physical) {
				return moerr.NewInternalErrorf(ctx, "ALTER COPY MASTER index %q does not match partition %q", master.IndexName, part.PartitionTableName)
			}
			if err = c.populateMasterIndexTable(dbName, physical, physical.Indexes[i], physical.TblId); err != nil {
				return err
			}
		}
	}
	return nil
}

func cloneUnaffectedIndexes(
	c *Compile,
	dbName string,
	skipIndexesCopy map[string]bool,
	newRel engine.Relation,
	oriTblDef *plan.TableDef,
	cloneSnapshot *plan.Snapshot,
) (err error) {

	type IndexTypeInfo struct {
		IndexTableName string
		AlgoTableType  string
	}

	type IndexTableInfo struct {
		Unique          bool
		IndexAlgo       string
		IndexAlgoParams string
		Indexes         []IndexTypeInfo
	}

	var (
		clone *table_clone.TableClone

		oriIdxTblDef *plan.TableDef
		oriIdxObjRef *plan.ObjectRef

		newTblDef = newRel.GetTableDef(c.proc.Ctx)

		oriIdxColNameToTblName = make(map[string]*IndexTableInfo)
		newIdxColNameToTblName = make(map[string]*IndexTableInfo)
	)

	logutil.Infof("cloneUnaffectedIndex: skipIndexesCopy %v\n", skipIndexesCopy)

	releaseClone := func() {
		if clone != nil {
			clone.Free(c.proc, false, err)
			reuse.Free[table_clone.TableClone](clone, nil)
			clone = nil
		}
	}

	defer func() {
		releaseClone()
	}()

	for _, idxTbl := range oriTblDef.Indexes {

		// The planner identifies unaffected indexes by name, including plugin
		// indexes whose keys or included columns may have changed.
		if !skipIndexesCopy[idxTbl.IndexName] {
			continue
		}

		if !idxTbl.TableExist || len(idxTbl.IndexTableName) == 0 {
			continue
		}

		logutil.Infof("cloneUnaffectedIndex: old %s parts %v\n", idxTbl.IndexTableName, idxTbl.Parts)

		m, ok := oriIdxColNameToTblName[idxTbl.IndexName]
		if !ok {
			m = &IndexTableInfo{
				Unique:          idxTbl.Unique,
				IndexAlgo:       idxTbl.IndexAlgo,
				IndexAlgoParams: idxTbl.IndexAlgoParams,
				Indexes:         make([]IndexTypeInfo, 0, 3),
			}

		}

		m.Indexes = append(m.Indexes,
			IndexTypeInfo{IndexTableName: idxTbl.IndexTableName,
				AlgoTableType: idxTbl.IndexAlgoTableType})
		oriIdxColNameToTblName[idxTbl.IndexName] = m
	}

	for _, idxTbl := range newTblDef.Indexes {
		if !idxTbl.TableExist || len(idxTbl.IndexTableName) == 0 {
			continue
		}

		m, ok := newIdxColNameToTblName[idxTbl.IndexName]
		if !ok {
			m = &IndexTableInfo{
				Unique:          idxTbl.Unique,
				IndexAlgo:       idxTbl.IndexAlgo,
				IndexAlgoParams: idxTbl.IndexAlgoParams,
				Indexes:         make([]IndexTypeInfo, 0, 3),
			}
		}

		m.Indexes = append(m.Indexes,
			IndexTypeInfo{IndexTableName: idxTbl.IndexTableName,
				AlgoTableType: idxTbl.IndexAlgoTableType})
		newIdxColNameToTblName[idxTbl.IndexName] = m
		logutil.Infof("cloneUnaffectedIndex: new %s parts %v\n", idxTbl.IndexTableName, idxTbl.Parts)
	}

	cctx := compilerContext{
		ctx:       c.proc.Ctx,
		defaultDB: dbName,
		engine:    c.e,
		proc:      c.proc,
	}

	for idxName, oriIdxTblNames := range oriIdxColNameToTblName {
		newIdxTblNames, ok := newIdxColNameToTblName[idxName]
		if !ok {
			continue
		}

		// IsAsync is the canonical resolution: identity-always-async
		// (HNSW/CAGRA/IVF-PQ), fulltext VERSION=2, or the per-index async param.
		// Used for both the whole-index skip below and the per-hidden-table
		// SkipWhenAsync skip further down.
		async, err := indexplugin.IsAsync(oriIdxTblNames.IndexAlgo, oriIdxTblNames.IndexAlgoParams)
		if err != nil {
			return err
		}

		// Per-algo clone semantics live entirely on the plugin's
		// AlterTableCloneBehavior, which declares two mutually exclusive
		// policies:
		//   - SkipWholeIndex: skip the entire index when async. Algorithms that
		//     leave every hidden table empty at CREATE and rebuild all of them
		//     via CDC from ts=0 (HNSW / CAGRA / IVF-PQ / fulltext).
		//   - DeleteBeforeClone + SkipWhenAsync (per hidden table): IVF-FLAT is
		//     the only case today. All three hidden tables get DELETE'd (the
		//     CREATE on the temp table already seeded them), entries are
		//     additionally skipped when async (CDC rebuilds entries from ts=0),
		//     while metadata + centroids ARE cloned so the sinker has a k-means
		//     model to write against.
		var cloneBehavior catalogplugin.AlterTableCloneBehavior
		if !oriIdxTblNames.Unique {
			if p, ok := indexplugin.Get(oriIdxTblNames.IndexAlgo); ok {
				cloneBehavior = p.Catalog().AlterTableCloneBehavior()
				// Whole-index skip is an EXPLICIT policy (SkipWholeIndex), not
				// inferred from UsesCDC — a CDC algorithm can still need its model
				// tables cloned (IVF-FLAT clones metadata + centroids and only
				// CDC-rebuilds entries via the per-hidden-table policy below).
				if async && cloneBehavior.SkipWholeIndex {
					logutil.Infof("cloneUnaffectedIndex: skip whole async index %v\n", oriIdxTblNames)
					continue
				}
			}
		}

		for _, oriIdxTblName := range oriIdxTblNames.Indexes {

			var newIdxTblName IndexTypeInfo
			found := false
			for _, idxinfo := range newIdxTblNames.Indexes {
				if oriIdxTblName.AlgoTableType == idxinfo.AlgoTableType {
					newIdxTblName = idxinfo
					found = true
					break
				}
			}

			if !found {
				continue
			}

			// Hidden tables that were seeded by the temp table's
			// CREATE-INDEX side effects must be emptied before the
			// clone copies source rows on top of the seed.
			if cloneBehavior.ContainsDelete(oriIdxTblName.AlgoTableType) {
				// delete all content but avoid truncate table with WHERE TRUE
				sql := fmt.Sprintf("DELETE FROM `%s`.`%s` WHERE TRUE", dbName, newIdxTblName.IndexTableName)
				if err := c.runSql(sql); err != nil {
					return err
				}
			}

			// Hidden tables the algorithm rebuilds via CDC from ts=0
			// on the new table — cloning them and letting CDC rebuild
			// produces duplicates.
			if async && cloneBehavior.ContainsSkipWhenAsync(oriIdxTblName.AlgoTableType) {
				logutil.Infof("cloneUnaffectedIndex: skip async index hidden table %v\n", oriIdxTblName)
				continue
			}

			logutil.Infof("cloneUnaffectedIndex: clone %v -> %v\n", oriIdxTblName, newIdxTblName)
			oriIdxObjRef, oriIdxTblDef, err = cctx.Resolve(dbName, oriIdxTblName.IndexTableName, cloneSnapshot)
			if err != nil {
				return err
			}
			if oriIdxObjRef == nil || oriIdxTblDef == nil {
				return moerr.NewTxnNeedRetryWithDefChanged(c.proc.Ctx)
			}

			clonePlan := plan.CloneTable{
				CreateTable:     nil,
				ScanSnapshot:    cloneSnapshot,
				SrcTableDef:     oriIdxTblDef,
				SrcObjDef:       oriIdxObjRef,
				DstDatabaseName: dbName,
				DstTableName:    newIdxTblName.IndexTableName,
			}

			if clone, err = constructTableClone(c, &clonePlan); err != nil {
				return err
			}

			if err = clone.Prepare(c.proc); err != nil {
				releaseClone()
				return err
			}

			if _, err = clone.Call(c.proc); err != nil {
				releaseClone()
				return err
			}

			releaseClone()

		}
	}

	return nil
}

// resolveAlterTemporaryTable refuses a stale session alias; callers also
// check the relation ID before taking locks or mutating its definition.
func resolveAlterTemporaryTable(c *Compile, dbName string, def *plan.TableDef) (string, error) {
	if session := c.proc.GetSession(); session != nil {
		if name, ok := session.GetTempTable(dbName, def.Name); ok {
			return name, nil
		}
	}
	return "", moerr.NewNoSuchTable(c.proc.Ctx, dbName, def.Name)
}

func alterTemporaryRenameTarget(c *Compile, dbName, oldAlias, physicalName, newAlias string) (string, error) {
	if oldAlias == newAlias {
		return physicalName, nil
	}
	if _, exists := c.proc.GetSession().GetTempTable(dbName, newAlias); exists {
		return "", moerr.NewTableAlreadyExists(c.proc.Ctx, newAlias)
	}
	return defines.GenTempTableName(c.proc.GetSessionInfo().SessionId, dbName, newAlias), nil
}

func renameTemporaryTableAlias(c *Compile, dbName, oldAlias, newAlias, physicalName string) error {
	owner, ok := c.proc.GetSession().(interface {
		RenameTempTable(context.Context, client.TxnOperator, string, string, string, string) error
	})
	if !ok {
		return moerr.NewInternalError(c.proc.Ctx, "temporary table rename requires a session owner")
	}
	return owner.RenameTempTable(c.proc.Ctx, c.proc.GetTxnOperator(), dbName, oldAlias, newAlias, physicalName)
}

func attachAlterTemporaryTableSession(c *Compile) context.Context {
	ctx := attachInternalExecutorSession(c.proc.Ctx, c.proc.GetSession())
	// A background session can have a different ID from its frontend owner.
	return context.WithValue(ctx, internalTemporaryTableSessionIDKey{}, c.proc.GetSessionInfo().SessionId)
}
