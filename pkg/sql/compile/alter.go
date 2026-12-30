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
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/reuse"
	moruntime "github.com/matrixorigin/matrixone/pkg/common/runtime"
	"github.com/matrixorigin/matrixone/pkg/common/sqlquote"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/defines"
	"github.com/matrixorigin/matrixone/pkg/frontend/databranchutils"
	"github.com/matrixorigin/matrixone/pkg/incrservice"
	indexplugin "github.com/matrixorigin/matrixone/pkg/indexplugin"
	catalogplugin "github.com/matrixorigin/matrixone/pkg/indexplugin/catalog"
	compileplugin "github.com/matrixorigin/matrixone/pkg/indexplugin/compile"
	"github.com/matrixorigin/matrixone/pkg/logutil"
	"github.com/matrixorigin/matrixone/pkg/objectio/ioutil"
	"github.com/matrixorigin/matrixone/pkg/partitionservice"
	"github.com/matrixorigin/matrixone/pkg/pb/api"
	"github.com/matrixorigin/matrixone/pkg/pb/lock"
	"github.com/matrixorigin/matrixone/pkg/pb/partition"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/pb/timestamp"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec"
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
	clearsRows               bool
}

type alterDataBranchLineageInspection struct {
	participates     bool
	onlyAlterHistory bool
	plan             alterDataBranchLineagePlan
}

// alterCopySourceRead binds the freshness check to the snapshot used by the
// source SELECT. The lineage timestamp is a physical-only historical boundary.
func alterCopySourceRead(sql string, plan alterDataBranchLineagePlan, txnSnapshot timestamp.Timestamp) (string, types.TS) {
	if plan.enabled && plan.fixedCopyTS {
		return sql + fmt.Sprintf(" {MO_TS = %d}", plan.cloneTS), types.BuildTS(plan.cloneTS, 0)
	}
	return sql, types.TimestampToTS(txnSnapshot)
}

// alterCopyValidationTS requires both the replica and the published lineage
// edge to cover every committed source mutation.
func alterCopyValidationTS(readTS types.TS, lineage alterDataBranchLineagePlan) types.TS {
	if lineage.enabled {
		edgeTS := types.BuildTS(lineage.cloneTS, 0)
		if edgeTS.LT(&readTS) {
			return edgeTS
		}
	}
	return readTS
}

func isExplicitAlterTxn(byBegin, autocommit bool) bool {
	return byBegin || !autocommit
}

func shouldUseFixedAlterCopySnapshot(snapshotAdvanced, txnHasWorkspaceHistory bool) bool {
	return snapshotAdvanced && !txnHasWorkspaceHistory
}

func alterCopyHasWorkspaceHistory(op client.TxnOperator, haveDDL bool) bool {
	opts := op.TxnOptions()
	return isExplicitAlterTxn(opts.GetByBegin(), opts.GetAutocommit()) ||
		haveDDL || op.GetWorkspace().WriteOffset() != 0
}

func alterDataBranchParticipationSQL(oldTableID uint64) string {
	return fmt.Sprintf(
		"select 1 from %s.%s where table_id = %d or p_table_id = %d limit 1",
		catalog.MO_CATALOG, catalog.MO_BRANCH_METADATA, oldTableID, oldTableID,
	)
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

func (c *Compile) alterTableParticipatesInDataBranch(oldTableID uint64) (bool, error) {
	probeSQL := alterDataBranchParticipationSQL(oldTableID)
	res, err := c.runSqlWithResult(probeSQL, int32(catalog.System_Account))
	if err != nil {
		return false, err
	}
	participates := false
	res.ReadRows(func(rows int, _ []*vector.Vector) bool {
		participates = rows > 0
		return false
	})
	res.Close()
	return participates, nil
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
	lockHistoricalSource bool,
) (bool, error) {
	accountID, err := defines.GetAccountId(c.proc.Ctx)
	if err != nil {
		return false, err
	}
	return alterCopyHistoricalSourceExists(func(accountID uint32, sql string) (executor.Result, error) {
		return c.runSqlWithResult(sql, int32(accountID))
	}, accountID, c.proc.GetSessionInfo().Account, databaseID, oldTableID, logicalID, lockHistoricalSource)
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
	accountID, err := defines.GetAccountId(c.proc.Ctx)
	if err != nil {
		return false, err
	}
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
	accountName := c.proc.GetSessionInfo().Account
	err = exec.ExecTxn(ctx, func(txn executor.TxnExecutor) error {
		hasHistory, err = alterCopyHistoricalSourceExists(func(accountID uint32, sql string) (executor.Result, error) {
			return txn.Exec(sql, executor.StatementOption{}.WithAccountID(accountID))
		}, accountID, accountName, databaseID, oldTableID, logicalID, false)
		return err
	}, executor.Options{}.WithAccountID(catalog.System_Account))
	return hasHistory, err
}

func (c *Compile) lockDataBranchLineageOwnerLifecycle() error {
	txnOp := c.proc.GetTxnOperator()
	if txnOp == nil || !txnOp.Txn().IsPessimistic() {
		return moerr.NewInternalError(c.proc.Ctx,
			"data branch lineage lifecycle writer requires a pessimistic transaction")
	}
	return databranchutils.LockLineageOwnerLifecycle(func(sql string) error {
		return c.runSqlWithAccountId(sql, int32(catalog.System_Account))
	})
}

// lockDataBranchLineageOwnerLifecyclePessimistic takes the lifecycle row lock
// before acquiring table locks. The later write barrier remains after any RC
// snapshot advancement so lineage publication uses the refreshed snapshot.
func (c *Compile) lockDataBranchLineageOwnerLifecyclePessimistic() error {
	return c.runSqlWithAccountId(
		databranchutils.LineageOwnerLifecyclePessimisticLockSQL(),
		int32(catalog.System_Account),
	)
}

func (c *Compile) inspectAlterDataBranchLineage(
	oldTableID, logicalID, databaseID uint64,
	statement string,
	lockHistoricalSource bool,
) (alterDataBranchLineageInspection, error) {
	dag, err := c.loadTableLineage(oldTableID)
	if err != nil {
		return alterDataBranchLineageInspection{}, err
	}
	inspection := alterDataBranchLineageInspection{participates: len(dag.Info) != 0}
	hasLiveLineage := false
	var ids []uint64
	if inspection.participates {
		var liveLogical bool
		ids, liveLogical = dag.LineageComponent(oldTableID)
		inspection.onlyAlterHistory = dag.OnlyAlterHistory(ids)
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
				statement, opts.GetByBegin(), opts.GetAutocommit(), op.Txn().IsPessimistic(),
			); err != nil {
				return alterDataBranchLineageInspection{}, err
			}
		}
		hasLiveLineage = dag.SubtreeHasLiveNode(oldTableID)
	}
	preserveHistoricalSource := false
	if !hasLiveLineage {
		if preserveHistoricalSource, err = c.alterTableHasHistoricalBranchSource(
			oldTableID, logicalID, databaseID, lockHistoricalSource,
		); err != nil {
			return alterDataBranchLineageInspection{}, err
		}
		if !preserveHistoricalSource && inspection.participates {
			preserveHistoricalSource, err = c.alterHasHistoricalLogicalBranch(dag, ids)
			if err != nil {
				return alterDataBranchLineageInspection{}, err
			}
		}
		if !preserveHistoricalSource {
			return inspection, nil
		}
	}

	inspection.plan = alterDataBranchLineagePlan{
		enabled:                  true,
		preserveHistoricalSource: preserveHistoricalSource,
	}
	return inspection, nil
}

func (c *Compile) prepareAlterDataBranchLineage(
	oldTableID, logicalID, databaseID uint64,
	statement string,
) (alterDataBranchLineagePlan, error) {
	inspection, err := c.inspectAlterDataBranchLineage(
		oldTableID, logicalID, databaseID, statement, true,
	)
	if err != nil || !inspection.participates {
		return inspection.plan, err
	}
	if err = c.compactExpiredAlterDataBranchLineage(time.Time{}); err != nil {
		return alterDataBranchLineagePlan{}, err
	}
	inspection, err = c.inspectAlterDataBranchLineage(oldTableID, logicalID, databaseID, statement, true)
	return inspection.plan, err
}

func (c *Compile) completeAlterDataBranchLineagePlan(
	lineagePlan alterDataBranchLineagePlan,
	oldTableID, logicalID, databaseID uint64,
) (alterDataBranchLineagePlan, error) {
	if lineagePlan.enabled {
		return lineagePlan, nil
	}
	hasLatestHistory, err := c.alterTableHasLatestHistoricalBranchSource(
		oldTableID, logicalID, databaseID,
	)
	if err != nil {
		return alterDataBranchLineagePlan{}, err
	}
	if hasLatestHistory {
		lineagePlan.enabled = true
		lineagePlan.preserveHistoricalSource = true
	}
	return lineagePlan, nil
}

func validateAlterDataBranchLineageColumnReplacement(
	qry *plan.AlterTable,
	lineagePlan alterDataBranchLineagePlan,
) error {
	if !lineagePlan.enabled {
		return nil
	}
	columnName, replaced := alterCopySameStatementColumnReplacement(qry)
	if replaced {
		return moerr.NewNotSupportedNoCtxf(
			"ALTER on a data-branch lineage cannot drop and add column '%s' in the same statement",
			columnName,
		)
	}
	return nil
}

func validateAlterDataBranchLineageTxn(statement string, byBegin, autocommit, _ bool) error {
	if isExplicitAlterTxn(byBegin, autocommit) {
		return moerr.NewNotSupportedNoCtxf(
			"%s on a data-branch lineage is not supported inside an explicit transaction", statement,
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
	query alterDataBranchQuery,
) (map[uint64]databranchutils.HistoricalLineageEdge, error) {
	res, err := query(alterDataBranchLineageEdgeSQL())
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
	})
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

func loadAlterDataBranchSnapshotTableIDs(
	query alterDataBranchQuery, sources []databranchutils.HistoricalSource, tableIDs []uint64,
) ([]uint64, error) {
	var tables []uint64
	for _, sql := range databranchutils.HistoricalSnapshotTableQueries(sources, tableIDs, 0) {
		res, err := query(sql)
		if err != nil {
			res.Close()
			return nil, err
		}
		res.ReadRows(func(rows int, cols []*vector.Vector) bool {
			if rows != 0 {
				tables = append(tables, vector.MustFixedColNoTypeCheck[uint64](cols[0])...)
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

func (c *Compile) alterHasHistoricalLogicalBranch(dag databranchutils.BranchReclaimDag, ids []uint64) (bool, error) {
	retired, branchOwners := dag.RetiredLogicalBranches(ids)
	if len(retired) == 0 {
		return false, nil
	}
	query := func(owner uint32, sql string) (executor.Result, error) {
		return c.runSqlWithResult(sql, int32(owner))
	}
	systemQuery := func(sql string) (executor.Result, error) {
		return query(catalog.System_Account, sql)
	}
	owners := []uint32{catalog.System_Account}
	if len(branchOwners) != 0 {
		tenants, err := loadLineageSnapshotAccountIDs(systemQuery, nil, branchOwners)
		if err != nil {
			return false, err
		}
		owners = append(owners, tenants...)
	}
	var sources []databranchutils.HistoricalSource
	for _, owner := range owners {
		local, err := loadAlterDataBranchSnapshots(func(sql string) (executor.Result, error) {
			return query(owner, sql)
		})
		if err != nil {
			return false, err
		}
		sources = append(sources, local...)
	}
	historical, err := loadAlterDataBranchSnapshotTableIDs(systemQuery,
		dag.HistoricalSnapshotSourcesForRetiredBranches(sources, retired), retired)
	return len(historical) != 0, err
}

func completeAlterLineageCompactionPlan(
	dag databranchutils.BranchReclaimDag, edges map[uint64]databranchutils.HistoricalLineageEdge,
	now time.Time, query func(uint32, string) (executor.Result, error),
) (databranchutils.AlterLineageCompactionPlan, error) {
	systemQuery := func(sql string) (executor.Result, error) { return query(catalog.System_Account, sql) }
	sources, err := loadAlterDataBranchHistoricalSourcesWithQuery(systemQuery, now)
	if err != nil {
		return databranchutils.AlterLineageCompactionPlan{}, err
	}
	loadTenantSnapshots := func(accounts []string, branchOwners []uint32) ([]databranchutils.HistoricalSource, error) {
		ids, err := loadLineageSnapshotAccountIDs(systemQuery, accounts, branchOwners)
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
	return databranchutils.CompleteAlterLineageCompactionPlan(dag, edges, sources, loadTenantSnapshots,
		func(sources []databranchutils.HistoricalSource, tableIDs []uint64) ([]uint64, error) {
			return loadAlterDataBranchSnapshotTableIDs(systemQuery, sources, tableIDs)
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

// compactExpiredAlterDataBranchLineage is ALTER's opportunistic expiry
// hook. DROP paths compact synchronously, but an active PITR can also stop
// covering an edge merely because its rolling retention window advances.
// Locking metadata first keeps the edge/snapshot pair atomic with the ALTER
// that will immediately decide whether to append a new edge.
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
	clearsRows bool,
) (creator uint32, level string) {
	nextLevel := databranchutils.NextAlterLineageLevel
	if clearsRows {
		nextLevel = databranchutils.NextTruncateLineageLevel
	}
	meta, ok := dag.Info[oldTableID]
	if !ok || meta.Deleted {
		return catalog.System_Account, nextLevel("")
	}
	return uint32(meta.Creator), nextLevel(meta.Level)
}

// preserveAlterDataBranchLineage publishes a physical rebuild edge for COPY
// ALTER and TRUNCATE when the old generation still has lineage owners. The
// matching snapshot pins the old generation until every later generation and
// descendant has been dropped.
func (c *Compile) preserveAlterDataBranchLineage(
	plan alterDataBranchLineagePlan,
	oldTableID, newTableID uint64,
	databaseName, tableName string,
) error {
	if !plan.enabled {
		participates, err := c.alterTableParticipatesInDataBranch(oldTableID)
		if err != nil || !participates {
			return err
		}
	}
	dag, err := c.loadAlterDataBranchDAG(true)
	if err != nil {
		return err
	}
	if !dag.SubtreeHasLiveNode(oldTableID) && !plan.preserveHistoricalSource {
		return nil
	}
	if !plan.enabled {
		return moerr.NewTxnNeedRetryWithDefChanged(c.proc.Ctx)
	}

	return c.writeAlterDataBranchLineage(plan, dag, oldTableID, newTableID, databaseName, tableName)
}

func (c *Compile) writeAlterDataBranchLineage(
	plan alterDataBranchLineagePlan, dag databranchutils.BranchReclaimDag,
	oldTableID, newTableID uint64, databaseName, tableName string,
) error {
	snapshotID, err := uuid.NewV7()
	if err != nil {
		return err
	}
	creator, lineageLevel := alterDataBranchLineageMetadata(dag, oldTableID, plan.clearsRows)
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

type alterAutoIncrementResetCleanup struct {
	c             *Compile
	tableIDs      []uint64
	tracked       map[uint64]struct{}
	copyRows      uint64
	copyCompleted bool
}

func newAlterAutoIncrementResetCleanup(c *Compile) *alterAutoIncrementResetCleanup {
	return &alterAutoIncrementResetCleanup{
		c:       c,
		tracked: make(map[uint64]struct{}),
	}
}

func (cleanup *alterAutoIncrementResetCleanup) track(tableID uint64) {
	if _, ok := cleanup.tracked[tableID]; ok {
		return
	}
	cleanup.tracked[tableID] = struct{}{}
	cleanup.tableIDs = append(cleanup.tableIDs, tableID)
}

// Retiring a successful private generation must discard its reset explicitly;
// finish(nil) intentionally leaves the published generation's allocator intact.
func (cleanup *alterAutoIncrementResetCleanup) discard(tableID uint64) error {
	if _, ok := cleanup.tracked[tableID]; !ok {
		return nil
	}
	if err := incrservice.GetAutoIncrementService(cleanup.c.proc.GetService()).DiscardOffsetReset(
		cleanup.c.proc.Ctx, tableID, cleanup.c.proc.GetTxnOperator(),
	); err != nil {
		return err
	}
	delete(cleanup.tracked, tableID)
	cleanup.tableIDs = slices.DeleteFunc(cleanup.tableIDs, func(id uint64) bool { return id == tableID })
	return nil
}

func (cleanup *alterAutoIncrementResetCleanup) finish(statementErr *error) {
	if *statementErr == nil && cleanup.c.proc.Ctx != nil {
		*statementErr = cleanup.c.proc.Ctx.Err()
	}
	if *statementErr == nil {
		// Only a fully successful COPY reports the base rows of the final
		// replacement generation. Catalog, index and allocator writes do not
		// contribute to the user-visible count.
		if cleanup.copyCompleted {
			cleanup.c.setAffectedRows(cleanup.copyRows)
		}
		return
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
	var cleanupErr error
	for _, tableID := range cleanup.tableIDs {
		cleanupErr = errors.Join(
			cleanupErr,
			svc.DiscardOffsetReset(ctx, tableID, cleanup.c.proc.GetTxnOperator()),
		)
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

func isAlterAffectedPluginIndex(indexDef *plan.IndexDef, affected []string) bool {
	if indexDef == nil || len(affected) == 0 {
		return false
	}
	if slices.Contains(affected, indexDef.IndexName) {
		return true
	}
	for _, part := range indexDef.Parts {
		if isAlterAffectedColumnName(affected, part) {
			return true
		}
	}
	for _, col := range indexDef.IncludedColumns {
		if isAlterAffectedColumnName(affected, col) {
			return true
		}
	}
	return false
}

func isAlterRebuiltPluginIndex(
	indexDef *plan.IndexDef,
	affected []string,
	newPluginIndexes map[string]bool,
) bool {
	return indexDef != nil &&
		(newPluginIndexes[indexDef.IndexName] || isAlterAffectedPluginIndex(indexDef, affected))
}

func isAlterAffectedColumnName(affected []string, name string) bool {
	if slices.Contains(affected, name) {
		return true
	}
	resolved := catalog.ResolveAlias(name)
	return resolved != name && slices.Contains(affected, resolved)
}

func alterCopyStatementOption(alterOpt *plan.AlterCopyOpt) executor.StatementOption {
	return executor.StatementOption{}.WithDisableLock().WithAlterCopyOpt(alterOpt)
}

func alterCopyPkPrecheckColumns(tableDef *plan.TableDef) []string {
	if tableDef == nil || tableDef.GetPkey() == nil {
		return nil
	}
	pk := tableDef.GetPkey()
	if len(pk.GetNames()) > 0 {
		return slices.DeleteFunc(slices.Clone(pk.GetNames()), func(name string) bool { return name == "" })
	}

	pkColName := pk.GetPkeyColName()
	if pkColName == "" || catalog.IsFakePkName(pkColName) || pkColName == catalog.CPrimaryKeyColName {
		return nil
	}
	return []string{pkColName}
}

func alterCopyPkColumnValueUnchanged(oldCol, newCol *plan.ColDef) bool {
	if oldCol == nil || newCol == nil {
		return false
	}
	// Generated keys are recomputed by the copy INSERT and can change when a
	// dependency changes even if the generated column's own type is unchanged.
	// Source-side prechecks therefore cannot prove target-key uniqueness.
	if oldCol.GetGeneratedCol() != nil || newCol.GetGeneratedCol() != nil {
		return false
	}
	oldTyp := oldCol.GetTyp()
	newTyp := newCol.GetTyp()
	return oldTyp.GetId() == newTyp.GetId() &&
		oldTyp.GetAutoIncr() == newTyp.GetAutoIncr() &&
		oldTyp.GetWidth() == newTyp.GetWidth() &&
		oldTyp.GetScale() == newTyp.GetScale() &&
		oldTyp.GetCharset() == newTyp.GetCharset() &&
		oldTyp.GetCollationVersion() == newTyp.GetCollationVersion() &&
		oldTyp.GetTable() == newTyp.GetTable() &&
		oldTyp.GetEnumvalues() == newTyp.GetEnumvalues()
}

// Only precheck source rows when the copied PK columns keep value-preserving
// definitions. If ALTER changes the key value during copy, insert-time dedup
// must remain enabled for the target table.
func getAlterCopyPkPrecheck(qry *plan.AlterTable) (pkCols []string, checkNotNull bool) {
	if qry == nil || qry.Options == nil || qry.Options.GetSkipPkDedup() {
		return nil, false
	}

	pkCols = alterCopyPkPrecheckColumns(qry.CopyTableDef)
	if len(pkCols) == 0 {
		return nil, false
	}
	for _, colName := range pkCols {
		oldCol := plan2.FindColumn(qry.GetTableDef().GetCols(), colName)
		newCol := plan2.FindColumn(qry.CopyTableDef.GetCols(), colName)
		if !alterCopyPkColumnValueUnchanged(oldCol, newCol) {
			return nil, false
		}
		// ChangeTblColIdMap is the compiler-side ownership proof that the target
		// key is populated from this old column. Without it, a same-name DROP/ADD
		// may populate every target row from one default value; checking the old
		// column for duplicates would then say nothing about the copied key.
		mappedCol, ok := qry.ChangeTblColIdMap[oldCol.ColId]
		if !ok || mappedCol == nil || !strings.EqualFold(mappedCol.Name, newCol.Name) {
			return nil, false
		}
		if !oldCol.GetNotNull() && !oldCol.GetTyp().NotNullable {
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
			if mappedCol != nil && strings.EqualFold(mappedCol.Name, newCol.Name) {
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

func cloneAlterCopyOpt(opt *plan.AlterCopyOpt) *plan.AlterCopyOpt {
	if opt == nil {
		return nil
	}
	clone := *opt
	if opt.SkipUniqueIdxDedup != nil {
		clone.SkipUniqueIdxDedup = make(map[string]bool, len(opt.SkipUniqueIdxDedup))
		for k, v := range opt.SkipUniqueIdxDedup {
			clone.SkipUniqueIdxDedup[k] = v
		}
	}
	if opt.SkipIndexesCopy != nil {
		clone.SkipIndexesCopy = make(map[string]bool, len(opt.SkipIndexesCopy))
		for k, v := range opt.SkipIndexesCopy {
			clone.SkipIndexesCopy[k] = v
		}
	}
	if opt.NewPluginIndexes != nil {
		clone.NewPluginIndexes = make(map[string]bool, len(opt.NewPluginIndexes))
		for k, v := range opt.NewPluginIndexes {
			clone.NewPluginIndexes[k] = v
		}
	}
	return &clone
}

// alterCopyIndexOptions finalizes clone eligibility against the materialized
// layouts. CREATE assigns sequence numbers, and MASTER stores them in its keys.
func alterCopyIndexOptions(
	ctx context.Context,
	opt *plan.AlterCopyOpt,
	planned, replica *plan.TableDef,
	getSourceDef func(context.Context) *plan.TableDef,
	partitions []alterCopyPartition,
	samePartitionLayout bool,
) (*plan.AlterCopyOpt, error) {
	for _, part := range partitions {
		for _, index := range replica.GetIndexes() {
			if catalog.IsMasterIndexAlgo(index.IndexAlgo) && !masterIndexSeqnumsMatch(index, replica, part.replica) {
				return nil, moerr.NewInternalErrorf(ctx, "ALTER COPY MASTER index %q has different column sequence numbers in partition %q", index.IndexName, part.replica.GetName())
			}
		}
	}

	skip := opt.GetSkipIndexesCopy()
	if len(skip) == 0 {
		return opt, nil
	}
	effective := opt
	var source *plan.TableDef
	for _, index := range planned.GetIndexes() {
		if !skip[index.IndexName] || !catalog.IsMasterIndexAlgo(index.IndexAlgo) {
			continue
		}
		if source == nil {
			source = getSourceDef(ctx)
			if source.GetTblId() != planned.GetTblId() || source.GetVersion() != planned.GetVersion() {
				return nil, moerr.NewTxnNeedRetryWithDefChanged(ctx)
			}
		}
		if samePartitionLayout && masterIndexSeqnumsMatch(index, source, replica) &&
			!slices.ContainsFunc(partitions, func(part alterCopyPartition) bool {
				return !masterIndexSeqnumsMatch(index, part.source, part.replica)
			}) {
			continue
		}
		if effective == opt {
			effective = cloneAlterCopyOpt(opt)
		}
		delete(effective.SkipIndexesCopy, index.IndexName)
	}
	return effective, nil
}

func masterIndexSeqnumsMatch(index *plan.IndexDef, source, replica *plan.TableDef) bool {
	for _, name := range index.Parts {
		oldPos, oldOK := source.GetName2ColIndex()[name]
		newPos, newOK := replica.GetName2ColIndex()[name]
		if !oldOK || !newOK || source.Cols[oldPos].Seqnum != replica.Cols[newPos].Seqnum {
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
					return nil, moerr.NewConstraintViolation(c.proc.Ctx, fmt.Sprintf("Column '%s' cannot be null", pkCols[i]))
				}
			}
			return nil, moerr.NewConstraintViolation(c.proc.Ctx, fmt.Sprintf("Column '%s' cannot be null", pkCols[0]))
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

	opt := cloneAlterCopyOpt(qry.Options)
	if opt.TargetTableName == "" {
		opt.TargetTableName = qry.CopyTableDef.GetName()
	}
	opt.SkipPkDedup = true
	return opt, nil
}

// Regenerated DDL cannot express the source table's catalog identity or relkind.
func alterCopyCreateOptions(qry *plan.AlterTable, source defines.TableIdentity) executor.StatementOption {
	// The temporary relation is not externally visible. Its parent backrefs are
	// reconciled after the original relation is replaced, so avoid materializing
	// an intermediate parent->temporary-table relationship here.
	//
	// The replica intentionally keeps the source CHECK constraint names: it
	// replaces the source table, it is not an unrelated sibling, so the 3822
	// duplicate-name scan does not apply.
	opts := executor.StatementOption{}.
		WithIgnoreForeignKey().
		WithSkipIndexTaskRegistration().
		WithTrustedCheckConstraintNames()
	return opts.WithDisableLock().WithReplacementTable(source).WithKeepRelKind(qry.GetTableDef().GetTableType())
}

func (c *Compile) lockAlterCopySource(
	dbSource engine.Database,
	dbName, tblName string,
	originRel engine.Relation,
	qry *plan.AlterTable,
) error {
	txn := c.proc.GetTxnOperator().Txn()
	if !txn.IsPessimistic() {
		return nil
	}

	var retryErr error
	if err := lockMoDatabase(c, dbName, lock.LockMode_Shared); err != nil {
		return err
	}
	if err := lockMoTable(c, dbName, tblName, lock.LockMode_Exclusive); err != nil {
		if !moerr.IsMoErrCode(err, moerr.ErrTxnNeedRetry) &&
			!moerr.IsMoErrCode(err, moerr.ErrTxnNeedRetryWithDefChanged) {
			return err
		}
		retryErr = moerr.NewTxnNeedRetryWithDefChanged(c.proc.Ctx)
	}
	lockSourceTable := lockTable
	if txn.IsRCIsolation() && !qry.GetTableDef().GetIsTemporary() {
		// The locked publication path revalidates and can rebuild a stale
		// private copy. Retain definition-change errors from the lock fence.
		lockSourceTable = lockTableForSnapshotRefresh
	}
	if err := lockSourceTable(c.proc.Ctx, c.e, c.proc, originRel, dbName, true); err != nil {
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
	if qry.TableDef.Indexes != nil {
		for _, indexdef := range qry.TableDef.Indexes {
			if !indexdef.TableExist {
				continue
			}
			err := lockIndexTableForAlter(
				c.proc.Ctx,
				dbSource,
				c.e,
				c.proc,
				tblName,
				qry.TableDef.TblId,
				indexdef,
				retryErr != nil,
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
	return retryErr
}

func (c *Compile) alterCopySourceChangedSinceCopy(
	rel engine.Relation,
	mustExceed types.TS,
) (bool, error) {
	if mustExceed.IsEmpty() {
		mustExceed = mustExceed.Next()
	}
	ctx := c.proc.Ctx
	if ctx == nil {
		ctx = c.proc.GetTopContext()
		if ctx == nil {
			ctx = context.Background()
		}
	}
	if creator, ok := rel.(engine.RelationCreatedInCurrentTxn); ok {
		created, err := creator.CreatedInCurrentTxn(ctx)
		if err != nil {
			return false, err
		}
		if created {
			return false, nil
		}
	}
	provider, ok := rel.(engine.SourceCommitTSAfterCopyProvider)
	if !ok {
		return false, moerr.NewInternalError(
			ctx, "ALTER COPY source does not support source commit timestamp validation",
		)
	}
	sourceCommitTS, err := provider.SourceCommitTSAfterCopy(ctx, mustExceed)
	if err != nil {
		return false, err
	}
	return sourceCommitTS.GT(&mustExceed), nil
}

func (c *Compile) alterCopyPostPublicationConflict(reason string) error {
	return moerr.NewTxnWriteConflict(
		c.proc.Ctx, "ALTER COPY source changed after physical preparation: "+reason,
	)
}

func (c *Compile) alterCopyPostPublicationRetryConflict(err error) error {
	if moerr.IsMoErrCode(err, moerr.ErrTxnNeedRetry) ||
		moerr.IsMoErrCode(err, moerr.ErrTxnNeedRetryWithDefChanged) {
		return c.alterCopyPostPublicationConflict("source admission changed")
	}
	return err
}

// alterCopyStaleRefreshTerminatingError enforces the stale-refresh policy of
// a source-changed ALTER COPY: once the refresh starts, every later failure
// must terminate the transaction - never a retry under retained locks. Errors
// the shared transaction policy already treats as fatal and non-retryable keep
// their own identity; every other failure, including the lock-wait-timeout
// family now statement-scoped in the shared policy and the retry family, is
// converted into the terminating write-conflict verdict that the shared policy
// already treats as fatal to the whole transaction.
func (c *Compile) alterCopyStaleRefreshTerminatingError(err error) error {
	if err == nil {
		return nil
	}
	if moerr.MustRollbackTxn(err) && !c.isRetryErr(err) {
		return err
	}
	return c.alterCopyPostPublicationConflict("stale source refresh failed: " + err.Error())
}

// retireAlterCopyReplica is called only after RC admission and all source locks
// have succeeded. A scoped caller supplies exact private-root authority; the
// default receipt borrows broad ownership. Neither receipt grants admission.
// Verify every physical member before giving the complete DROP path authority
// over a replica which deliberately shares the public source's logical ID.
func (c *Compile) retireAlterCopyReplica(
	db engine.Database, database, name string, replica engine.Relation,
	sourceID uint64, cleanup *alterAutoIncrementResetCleanup,
	authority ...dropLifecycleAdmission,
) error {
	ctx := c.proc.Ctx
	created, ok := c.proc.GetTxnOperator().GetWorkspace().(client.TableCreationView)
	if !ok {
		return moerr.NewInternalError(ctx, "ALTER COPY cannot prove private replica ownership")
	}
	seen := make(map[uint64]string)
	var validate func(string, uint64) error
	validate = func(table string, expected uint64) error {
		rel, err := db.Relation(ctx, table, nil)
		if err != nil {
			return err
		}
		id := rel.GetTableID(ctx)
		if id == sourceID || !created.IsTableCreatedInTxn(id) || (expected != 0 && id != expected) {
			return moerr.NewInternalErrorf(ctx, "ALTER COPY replica member %s is not owned by this preparation", table)
		}
		if previous, exists := seen[id]; exists {
			if previous != table {
				return moerr.NewInternalError(ctx, "ALTER COPY replica member identity changed")
			}
			return nil
		}
		seen[id] = table
		for _, index := range rel.GetTableDef(ctx).GetIndexes() {
			if index.TableExist {
				if err := validate(index.IndexTableName, 0); err != nil {
					return err
				}
			}
		}
		if extra := rel.GetExtraInfo(); extra != nil && features.IsPartitioned(extra.FeatureFlag) {
			metadata, err := c.proc.GetPartitionService().GetPartitionMetadata(ctx, id, c.proc.GetTxnOperator())
			if err != nil {
				return err
			}
			if metadata.TableID != id || len(metadata.Partitions) == 0 {
				return moerr.NewInternalError(ctx, "ALTER COPY private partition metadata is unavailable")
			}
			for _, part := range metadata.Partitions {
				if err := validate(part.PartitionTableName, part.PartitionID); err != nil {
					return err
				}
			}
		}
		return nil
	}
	if err := validate(name, replica.GetTableID(ctx)); err != nil {
		return err
	}
	admission := dropLifecycleAdmission{}
	if len(authority) != 0 {
		admission = authority[0]
		if len(authority) != 1 || admission.rootID != replica.GetTableID(ctx) ||
			!scopedAlterCopyDefinition(replica.GetTableDef(ctx)) {
			return moerr.NewInternalError(ctx, "invalid scoped ALTER COPY retirement authority")
		}
	}
	for id := range seen {
		if err := cleanup.discard(id); err != nil {
			return err
		}
	}
	return c.withDropLifecycle(admission, func() error {
		return c.runSqlWithOptions("drop table "+sqlquote.QualifiedIdent(database, name),
			executor.StatementOption{}.WithDisableLock().WithIgnoreForeignKey().
				WithIgnorePublish().WithSkipDataBranchReclaim())
	})
}

func (s *Scope) AlterTableCopy(c *Compile) (err error) {
	cleanup := newAlterAutoIncrementResetCleanup(c)
	defer cleanup.finish(&err)
	return s.alterTableCopy(c, cleanup)
}

func (s *Scope) alterTableCopy(c *Compile, cleanup *alterAutoIncrementResetCleanup) (err error) {
	qry := s.Plan.GetDdl().GetAlterTable()
	dbName := qry.Database

	if dbName == "" {
		dbName = c.db
	}
	tblName := qry.GetTableDef().GetName()
	isTemp := qry.TableDef.IsTemporary
	if isTemp {
		var err error
		tblName, err = resolveAlterTemporaryTable(c, dbName, qry.TableDef)
		if err != nil {
			return err
		}
		originalCtx := c.proc.Ctx
		c.proc.Ctx = attachInternalExecutorSession(originalCtx, c.proc.GetSession())
		defer func() { c.proc.Ctx = originalCtx }()
		// The execution options are resolved to physical names below. A retry
		// must start from the original logical plan.
		executionPlan := *qry
		qry = &executionPlan
		qry.Options = cloneAlterCopyOpt(qry.Options)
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

	if isTemp && originRel.GetTableID(c.proc.Ctx) != qry.TableDef.TblId {
		return moerr.NewTxnNeedRetryWithDefChanged(c.proc.Ctx)
	}
	if !isTemp {
		// The replica is a trusted physical replacement, but ADD CHECK still
		// authors new logical identities. Validate them before any replica or
		// lineage catalog effects, excluding the source's inherited names.
		previous, err := checkConstraintIdentities(c.proc.Ctx, qry.TableDef)
		if err != nil {
			return err
		}
		if err := c.validateIntroducedCheckConstraintNames(dbName, tblName,
			previous, qry.CopyTableDef.GetChecks()); err != nil {
			return err
		}
	}

	replacementAdmission := dropLifecycleAdmission{}
	oldId := originRel.GetTableID(c.proc.Ctx)
	var sourceDatabaseID uint64
	originDef := originRel.GetTableDef(c.proc.Ctx)
	databaseID := originDef.GetDbId()
	sourceLogicalID := plan2.SnapshotTableID(originDef)
	sourceDefVersion := originDef.GetVersion()
	lineagePlan := alterDataBranchLineagePlan{}
	onlyAlterHistory := false
	initialSnapshotAdvanced := false
	lineageCloneTS := int64(0)
	lineageTxnOp := c.proc.GetTxnOperator()
	if isTemp && lineageTxnOp.Txn().IsPessimistic() {
		if err = c.lockAlterCopySource(dbSource, dbName, tblName, originRel, qry); err != nil {
			return err
		}
	}
	// The workspace owns snapshot advancement: AdvanceSnapshot relocates
	// transaction-local tombstones to their post-flush row locations before the
	// new snapshot is used. The advanced snapshot is therefore retained on
	// every return path; rewinding only the transaction timestamp would leave
	// the workspace and snapshot in different generations (see
	// databranchutils.AdvanceLineageSnapshot).
	if shouldAdvanceAlterDataBranchLineageSnapshot(
		lineageTxnOp.Txn().IsPessimistic(), lineageTxnOp.Txn().IsRCIsolation(),
	) {
		if lineageCloneTS, err = c.advanceAlterDataBranchLineageSnapshot(); err != nil {
			return err
		}
		initialSnapshotAdvanced = true
	}
	if !isTemp {
		inspection, inspectErr := c.inspectAlterDataBranchLineage(
			oldId, sourceLogicalID, databaseID, "ALTER", false,
		)
		if inspectErr != nil {
			return inspectErr
		}
		lineagePlan = inspection.plan
		onlyAlterHistory = inspection.onlyAlterHistory
		if lineagePlan, err = c.completeAlterDataBranchLineagePlan(
			lineagePlan, oldId, sourceLogicalID, databaseID,
		); err != nil {
			return err
		}
	}

	if err = validateAlterDataBranchLineageColumnReplacement(qry, lineagePlan); err != nil {
		return err
	}
	if initialSnapshotAdvanced {
		lineagePlan.cloneTS = lineageCloneTS
	} else {
		lineagePlan.cloneTS = c.proc.GetTxnOperator().SnapshotTS().PhysicalTime
	}
	// Capture caller history before private preparation adds its own DDL/writes.
	// Borrowed executors can have local writes without frontend BEGIN flags.
	txnHasWorkspaceHistory := alterCopyHasWorkspaceHistory(lineageTxnOp, c.getHaveDDL())
	if lineagePlan.enabled && initialSnapshotAdvanced {
		lineagePlan.fixedCopyTS = shouldUseFixedAlterCopySnapshot(
			initialSnapshotAdvanced,
			txnHasWorkspaceHistory,
		)
	}
	if initialSnapshotAdvanced {
		originRel, err = dbSource.Relation(c.proc.Ctx, tblName, nil)
		if err != nil {
			return err
		}
		if originRel.GetTableID(c.proc.Ctx) != oldId {
			return moerr.NewTxnNeedRetryWithDefChanged(c.proc.Ctx)
		}
	}

	// Read the live relation constraint instead of relying only on the planned
	// TableDef. A just-created foreign key can already be enforced by the engine
	// while the planner-facing cached definition still lacks ForeignKeyDef.
	sourceForeignKeys, sourceRefChildTbls, err := snapshotAlterCopyForeignKeyState(c.proc.Ctx, originRel)
	if err != nil {
		return err
	}
	sourceTableDef := qry.TableDef
	if !isTemp && !plan2.IsFkBannedDatabase(dbName) || len(qry.TableDef.Cols) > plan2.TableColumnCountLimit {
		sourceTableDef = originRel.CopyTableDef(c.proc.Ctx)
	}
	// A wide COPY allowance belongs to the live source generation, not the
	// potentially stale planner definition. Locks/snapshot refresh precede this.
	if len(qry.TableDef.Cols) > plan2.TableColumnCountLimit &&
		(sourceTableDef.TblId != qry.TableDef.TblId || sourceTableDef.Version != qry.TableDef.Version) {
		return moerr.NewTxnNeedRetryWithDefChanged(c.proc.Ctx)
	}
	if !isTemp && !plan2.IsFkBannedDatabase(dbName) {
		// Validate every potentially changed preexisting endpoint before creating
		// the replacement; planner metadata may predate a recently committed FK.
		// Constraints introduced by this statement are enforced while rows are
		// inserted into the replacement relation.
		if err = checkAlterCopyForeignKeyColumns(
			c, qry, sourceTableDef, sourceForeignKeys,
			sourceRefChildTbls, oldId, dbName, tblName,
		); err != nil {
			return err
		}
	}

	var preparationLockBaseline map[uint64]struct{}
	scalarCandidate := false
	lineageCandidate := false
	if !isTemp && c.isLifecycleRC() {
		if lineageCandidate, err = c.lineageAlterCopyEligible(qry, originRel, sourceTableDef, dbName, onlyAlterHistory); err != nil {
			return err
		}
		if !lineageCandidate {
			if scalarCandidate, err = c.scalarAlterCopyEligible(qry, originRel); err != nil {
				return err
			}
		}
		if lineageCandidate && originRel.GetTableDef(c.proc.Ctx).GetVersion() != qry.TableDef.GetVersion() {
			return moerr.NewTxnNeedRetryWithDefChanged(c.proc.Ctx)
		}
		if scalarCandidate || lineageCandidate {
			sourceDatabaseID = originRel.GetDBID(c.proc.Ctx)
		}
		if preparationLockBaseline, err = c.retainedLockTableIDs(); err != nil {
			return err
		}
	}

	var newRel engine.Relation
	var population *internalSequenceState
	var copyReadTS types.TS
	var copiedRows uint64
	copyTblName := qry.CopyTableDef.Name
	replicaCreated := false
	// Both generations use the same preparation, including index seeds and
	// allocator reconciliation. Only publication owns the source replacement.
	prepareReplica := func() error {
		var err error
		// 3. Create the temporary replica. Ignore parent back-reference publication;
		// those relationships are reconciled after the source relation is replaced.
		// Get logicalId from tableDef and pass it when creating the temporary table.
		createTmpOpts := alterCopyCreateOptions(qry, originRel.GetTableIdentity())
		err = func() error {
			originalCtx := c.proc.Ctx
			baseCtx := originalCtx
			if baseCtx == nil {
				baseCtx = c.proc.GetTopContext()
			}
			// The live source refresh above returns stored catalog expressions,
			// while the planned replacement already uses execution-owned repairs.
			// Replay must compare the same binding era or an unchanged folded
			// DEFAULT would be rebound under the ALTER session's settings.
			replaySource := plan2.CloneTableDefForPlan(sourceTableDef, true)
			bindCtx := &compilerContext{ctx: baseCtx, defaultDB: dbName, engine: c.e, proc: c.proc}
			if err := plan2.MigrateLegacyFloatStringTableDef(bindCtx, replaySource); err != nil {
				return err
			}
			if err := plan2.MigrateLegacyCatalogTableDef(baseCtx, c.proc, replaySource); err != nil {
				return err
			}
			replayCtx, err := plan2.WithAlterTableDDLReplay(baseCtx, dbName, replaySource, qry.CopyTableDef)
			if err != nil {
				return err
			}
			c.proc.Ctx = replayCtx
			defer func() { c.proc.Ctx = originalCtx }()
			if !isTemp {
				old := originRel.GetTableDef(originalCtx)
				// The retained-column map belongs to the planned generation.
				if old.GetTblId() == qry.TableDef.TblId && old.GetVersion() == qry.TableDef.Version {
					origins := queryPublicationCopyColumnOrigins(old, qry.CopyTableDef, originRel.GetExtraInfo(), qry.ChangeTblColIdMap)
					if len(origins) != 0 {
						c.proc.Ctx = api.WithCopyColumnOrigins(c.proc.Ctx, dbName, qry.CopyTableDef.Name, plan2.SnapshotTableID(old), origins)
					}
				}
			}
			create := func() error {
				run := func() error { return c.runSqlWithOptions(qry.CreateTmpTableSql, createTmpOpts) }
				if scalarCandidate {
					return c.withScalarAlterCopyCreate(dbName, qry.CopyTableDef, run)
				}
				return run()
			}
			if !isTemp && c.isLifecycleRC() {
				if scalarCandidate && replacementAdmission.rootID == 0 {
					// Initial private preparation has no lifecycle authority yet.
					// Its actual CREATE is certified separately before effects.
					return create()
				}
				return c.withDropLifecycle(replacementAdmission, create)
			}
			return create()
		}()
		if err != nil {
			c.proc.Error(c.proc.Ctx, "Create copy table for alter table",
				zap.String("databaseName", dbName),
				zap.String("origin tableName", qry.GetTableDef().Name),
				zap.String("copy tableName", qry.CopyTableDef.Name),
				zap.String("CreateTmpTableSql", qry.CreateTmpTableSql),
				zap.Error(err))
			return err
		}
		replicaCreated = true

		//4. obtain relation for new tables
		if isTemp {
			copyTblName, err = resolveAlterTemporaryTable(c, dbName, qry.CopyTableDef)
			if err != nil {
				return err
			}
			qry.Options.TargetTableName = copyTblName
		}
		newRel, err = dbSource.Relation(c.proc.Ctx, copyTblName, nil)
		if err != nil {
			c.proc.Error(c.proc.Ctx, "obtain new relation for copy table for alter table",
				zap.String("databaseName", dbName),
				zap.String("origin tableName", qry.GetTableDef().Name),
				zap.String("copy table name", qry.CopyTableDef.Name),
				zap.Error(err))
			return err
		}

		//5. copy the original table data to the temporary replica table
		alterCopyOpt, err := c.precheckAlterCopyPkDedup(dbName, tblName, qry)
		if err != nil {
			c.proc.Error(c.proc.Ctx, "precheck primary key for alter table copy",
				zap.String("databaseName", dbName),
				zap.String("origin tableName", qry.GetTableDef().Name),
				zap.String("copy tableName", qry.CopyTableDef.Name),
				zap.Error(err))
			return err
		}
		replica := newRel.GetTableDef(c.proc.Ctx)
		var copySnapshot *plan.Snapshot
		if lineagePlan.enabled && lineagePlan.fixedCopyTS {
			copySnapshot = &plan.Snapshot{TS: &timestamp.Timestamp{PhysicalTime: lineagePlan.cloneTS}}
		}
		partitions, sameLayout, err := c.resolveAlterCopyPartitions(dbName, dbSource, qry.TableDef, replica, copySnapshot)
		if err != nil {
			return err
		}
		alterCopyOpt, err = alterCopyIndexOptions(
			c.proc.Ctx, alterCopyOpt, qry.TableDef, replica, originRel.GetTableDef, partitions, sameLayout,
		)
		if err != nil {
			return err
		}
		opt := alterCopyStatementOption(alterCopyOpt)
		// The nested lock-free copy uses this transaction and does not open a
		// new statement. Capture its snapshot before preparing each generation.
		insertTmpDataSQL, readTS := alterCopySourceRead(qry.InsertTmpDataSql, lineagePlan, lineageTxnOp.SnapshotTS())
		copyReadTS = readTS
		copiedRows, err = func() (uint64, error) {
			restoreCtx := c.proc.Ctx
			if restoreCtx == nil {
				restoreCtx = c.proc.GetTopContext()
				if restoreCtx == nil {
					restoreCtx = context.Background()
				}
			}
			ctx := restoreCtx
			if shouldEnableAlterCopyPipelineFlush(alterCopyOpt) {
				ctx = context.WithValue(ctx, ioutil.PipelineFlushKey, true)
			}
			population = newPopulationSequenceState(c.proc)
			c.proc.Ctx = context.WithValue(ctx, internalSequenceStateKey{}, population)
			defer func() { c.proc.Ctx = restoreCtx }()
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
		if err = func() error {
			// Allocator reconciliation runs before the publication gate on the
			// outer ALTER context, and its allocator UPDATE publishes offsets for
			// the private replacement's own keys through a service executor. Mark
			// the statement tree so that SQL inherits the private-preparation
			// lock policy instead of arming catalog locks admission cannot
			// certify as private.
			originalCtx := c.proc.Ctx
			c.proc.Ctx = context.WithValue(originalCtx, lockFreeStatementTree{}, string(lineageTxnOp.Txn().ID))
			defer func() { c.proc.Ctx = originalCtx }()
			return c.reconcileAlterCopyAutoIncrement(
				dbName,
				qry.TableDef,
				qry.CopyTableDef,
				newRel,
				hasAlterAutoIncrementReset(qry.Actions),
				cleanup,
			)
		}(); err != nil {
			return err
		}

		// The parent holds index metadata and plugin seeds. Physical index
		// rows belong to the corresponding replica partitions.
		skip := alterCopyOpt.GetSkipIndexesCopy()
		if err = cloneUnaffectedIndexes(c, dbName, skip, qry.AffectedCols, qry.TableDef, replica, copySnapshot); err != nil {
			return err
		}
		for _, part := range partitions {
			if err = cloneUnaffectedIndexes(c, dbName, skip, qry.AffectedCols, part.source, part.replica, copySnapshot); err != nil {
				return err
			}
			for _, index := range part.replica.GetIndexes() {
				if index.TableExist && !skip[index.IndexName] && catalog.IsMasterIndexAlgo(index.IndexAlgo) {
					if err = c.populateMasterIndexTable(dbName, part.replica, index, executor.StatementOption{}.WithDisableLock()); err != nil {
						return err
					}
				}
			}
		}
		return nil
	}
	if isTemp {
		defer func() {
			if replicaCreated {
				c.proc.GetSession().RemoveTempTable(dbName, qry.CopyTableDef.Name)
			}
		}()
	}
	if err = prepareReplica(); err != nil {
		return err
	}
	// A nil clone snapshot uses the same transaction. Only reuse indexes
	// if its monotone snapshot stayed at the population frontier throughout.
	canRefresh := !txnHasWorkspaceHistory && !lineagePlan.enabled && qry.Database != "" &&
		copyReadTS == types.TimestampToTS(lineageTxnOp.SnapshotTS())
	scopedCopy := false
	var component databranchutils.BranchReclaimDag
	var sourceAdmission dropLifecycleAdmission

	if !isTemp {
		var publicationRel engine.Relation
		var componentIDs []uint64
		var liveLogicalBranch bool
		var publicationCopyTS int64
		if c.isLifecycleRC() {
			scopedWaitPolicy := lock.WaitPolicy_Wait
			privatePreparationLockTables, err := c.privatePreparationLockTables(preparationLockBaseline)
			if err != nil {
				return err
			}
			if scalarCandidate || lineageCandidate {
				dbSource, publicationRel, component, scopedWaitPolicy, err = c.admitScopedAlterCopyRC(dbName, tblName, oldId, privatePreparationLockTables)
				// The preflight may precede a branch publication. Only the
				// component locked at publication can authorize a shared COPY.
				scopedCopy = len(component.Info) == 0
				if err == nil && lineageCandidate {
					componentIDs, liveLogicalBranch = component.LineageComponent(oldId)
					opts := lineageTxnOp.TxnOptions()
					scopedCopy = isExplicitAlterTxn(opts.GetByBegin(), opts.GetAutocommit()) ||
						component.OnlyAlterHistory(componentIDs)
				}
				if err == nil && !scopedCopy {
					// K discovered late protection. Retained C/G/D/K forces a
					// nonwaiting G promotion; never restart physical preparation.
					err = c.admitLifecycleRC(nil, true)
				}
			} else {
				dbSource, publicationRel, err = c.admitBroadTableLifecycleRC(
					dbName, tblName, oldId, privatePreparationLockTables...,
				)
			}
			if err != nil {
				return c.alterCopyPostPublicationRetryConflict(err)
			}
			if scalarCandidate || lineageCandidate {
				// K and a successful G promotion each advance the frontier.
				// Resolve again before deriving any replacement-name domain.
				publicationRel, err = dbSource.Relation(c.proc.Ctx, tblName, nil)
				if err != nil {
					return c.alterCopyPostPublicationRetryConflict(err)
				}
				if publicationRel.GetTableID(c.proc.Ctx) != oldId || publicationRel.GetDBID(c.proc.Ctx) != sourceDatabaseID ||
					plan2.SnapshotTableID(publicationRel.GetTableDef(c.proc.Ctx)) != sourceLogicalID ||
					publicationRel.GetTableDef(c.proc.Ctx).GetVersion() != sourceDefVersion {
					return c.alterCopyPostPublicationConflict("source definition changed during admission")
				}
			}
			if plannedID := qry.TableDef.GetTblId(); plannedID != 0 && plannedID != oldId {
				return c.alterCopyPostPublicationConflict("planned relation id changed")
			}
			var added []*plan.AlterTableAddFk
			for _, action := range qry.Actions {
				if fk := action.GetAddFk(); fk != nil {
					added = append(added, fk)
				}
			}
			if scopedCopy {
				// The only admissible domain is fixed before any T acquisition.
				replacementAdmission.createNames = map[plan2.FkReferKey]struct{}{
					{Db: dbName, Tbl: tblName}: {}, {Db: dbName, Tbl: copyTblName}: {},
				}
				err = c.pinReplacementNames(replacementAdmission.createNames, scopedWaitPolicy)
			} else {
				policy := lock.WaitPolicy_Wait
				if scalarCandidate || lineageCandidate {
					policy = lock.WaitPolicy_FastFail
				}
				replacementAdmission.createNames, err = c.admitReplacementNames(
					dbName, tblName, qry.CopyTableDef.Name, publicationRel, added, policy,
				)
			}
			if err != nil {
				return c.alterCopyPostPublicationRetryConflict(err)
			}
		} else if lineageTxnOp.Txn().IsPessimistic() {
			if err = c.lockDataBranchLineageOwnerLifecyclePessimistic(); err != nil {
				return err
			}
			publicationRel = originRel
		} else {
			publicationRel = originRel
		}
		if err = c.lockAlterCopySource(
			dbSource, dbName, tblName, publicationRel, qry,
		); err != nil {
			return c.alterCopyPostPublicationRetryConflict(err)
		}
		if scopedCopy && lineageCandidate {
			// A table snapshot can commit on another CN while this COPY
			// acquires T, without changing the table definition or G.
			if err = c.advanceLifecycleAdmissionSnapshot(); err != nil {
				return c.alterCopyPostPublicationRetryConflict(err)
			}
		}
		if shouldAdvanceAlterDataBranchLineageSnapshot(
			lineageTxnOp.Txn().IsPessimistic(), lineageTxnOp.Txn().IsRCIsolation(),
		) {
			// The source metadata lock excludes new current-source branch clones.
			// Advance after lock acquisition so the postgate lineage probe sees a
			// branch that committed just before the lock was granted.
			if publicationCopyTS, err = c.advanceAlterDataBranchLineageSnapshot(); err != nil {
				return c.alterCopyPostPublicationRetryConflict(err)
			}
		}
		originRel, err = dbSource.Relation(c.proc.Ctx, tblName, nil)
		if err != nil {
			return c.alterCopyPostPublicationRetryConflict(err)
		}
		if originRel.GetTableID(c.proc.Ctx) != oldId || scopedCopy && (originRel.GetDBID(c.proc.Ctx) != sourceDatabaseID ||
			plan2.SnapshotTableID(originRel.GetTableDef(c.proc.Ctx)) != sourceLogicalID) {
			return c.alterCopyPostPublicationConflict("source relation was replaced")
		}
		if originRel.GetTableDef(c.proc.Ctx).GetVersion() != sourceDefVersion {
			return c.alterCopyPostPublicationConflict("source definition changed")
		}
		if scopedCopy {
			if err := c.validateScopedAlterCopyReplica(newRel, oldId, sourceDatabaseID, sourceLogicalID); err != nil {
				return err
			}
		}
		if scopedCopy && lineageCandidate {
			eligible, checkErr := c.lineageAlterCopyEligible(qry, originRel, originRel.GetTableDef(c.proc.Ctx), dbName, onlyAlterHistory)
			if checkErr != nil {
				return c.alterCopyPostPublicationRetryConflict(checkErr)
			}
			if !eligible || !scopedAlterCopyDefinition(newRel.GetTableDef(c.proc.Ctx)) {
				return c.alterCopyPostPublicationConflict("scoped ALTER COPY dependencies changed")
			}
		}
		if scopedCopy && !lineageCandidate {
			eligible, checkErr := c.scalarAlterCopyEligible(qry, originRel)
			if checkErr != nil {
				return c.alterCopyPostPublicationRetryConflict(checkErr)
			}
			privateShape, checkErr := scalarReplacementShape(c.proc.Ctx, newRel)
			if checkErr != nil {
				return checkErr
			}
			if !eligible || !privateShape || !scalarAlterCopyDefinition(newRel.GetTableDef(c.proc.Ctx)) {
				// All lower keys are retained: admitLifecycleRC derives FastFail,
				// and any newly discovered D/T names use FastFail too.
				if err = c.admitLifecycleRC(nil, true); err != nil {
					return c.alterCopyPostPublicationRetryConflict(err)
				}
				scopedCopy = false
				originRel, err = dbSource.Relation(c.proc.Ctx, tblName, nil)
				if err != nil {
					return c.alterCopyPostPublicationRetryConflict(err)
				}
				if originRel.GetTableID(c.proc.Ctx) != oldId || originRel.GetTableDef(c.proc.Ctx).GetVersion() != sourceDefVersion {
					return c.alterCopyPostPublicationConflict("source definition changed during promotion")
				}
				replacementAdmission.createNames, err = c.admitReplacementNames(
					dbName, tblName, copyTblName, originRel, nil, lock.WaitPolicy_FastFail)
				if err != nil {
					return c.alterCopyPostPublicationRetryConflict(err)
				}
				if publicationCopyTS, err = c.advanceAlterDataBranchLineageSnapshot(); err != nil {
					return c.alterCopyPostPublicationRetryConflict(err)
				}
			}
		}
		if scopedCopy {
			sourceAdmission = scopedAlterCopyReceipt(dbName, tblName, originRel, c.proc.Ctx)
			sourceAdmission.createNames = replacementAdmission.createNames
			replacementAdmission = sourceAdmission
		}
		if !scopedCopy {
			if err = c.lockDataBranchLineageOwnerLifecycle(); err != nil {
				return c.alterCopyPostPublicationRetryConflict(err)
			}
		}
		sourceChanged, sourceChangedErr := c.alterCopySourceChangedSinceCopy(
			originRel, copyReadTS,
		)
		if sourceChangedErr != nil {
			return c.alterCopyPostPublicationRetryConflict(sourceChangedErr)
		}
		if sourceChanged && !c.isLifecycleRC() {
			return c.alterCopyPostPublicationConflict("source data changed")
		}
		// A stale replica (including a stale lineage edge discovered below)
		// requires terminal cleanup if refresh or publication fails.
		defer func() {
			if sourceChanged && err != nil {
				err = c.alterCopyStaleRefreshTerminatingError(err)
			}
		}()
		sourceForeignKeys, sourceRefChildTbls, err = snapshotAlterCopyForeignKeyState(
			c.proc.Ctx, originRel,
		)
		if err != nil {
			return err
		}
		if !scopedCopy && !plan2.IsFkBannedDatabase(dbName) {
			if err = checkAlterCopyForeignKeyColumns(
				c, qry, originRel.CopyTableDef(c.proc.Ctx), sourceForeignKeys,
				sourceRefChildTbls, oldId, dbName, tblName,
			); err != nil {
				return err
			}
		}
		publicationPlan := alterDataBranchLineagePlan{}
		if !scopedCopy {
			publicationPlan, err = c.prepareAlterDataBranchLineage(oldId, sourceLogicalID, databaseID, "ALTER")
			if err != nil {
				return err
			}
			if publicationPlan, err = c.completeAlterDataBranchLineagePlan(publicationPlan, oldId, sourceLogicalID, databaseID); err != nil {
				return err
			}
		}
		publicationPlan.cloneTS = lineagePlan.cloneTS
		publicationPlan.fixedCopyTS = lineagePlan.fixedCopyTS
		if publicationPlan.enabled && publicationCopyTS != 0 {
			// A snapshot can commit while the replica is still private. The
			// historical cut must include that owner; freshness still uses the
			// replica's original read timestamp.
			publicationPlan.cloneTS = publicationCopyTS
		}
		if scopedCopy && lineageCandidate {
			if liveLogicalBranch {
				opts := lineageTxnOp.TxnOptions()
				return validateAlterDataBranchLineageTxn("ALTER", opts.GetByBegin(), opts.GetAutocommit(), true)
			}
			// G excludes broad owners, D excludes database-level owners, and
			// the source metadata lock excludes table-level snapshot creation.
			// K holds the component stable through publication of its new edge.
			covered, err := alterCopyHistoricalSourceExists(func(accountID uint32, sql string) (executor.Result, error) {
				return c.runSqlWithResult(sql, int32(accountID))
			}, accountId, c.proc.GetSessionInfo().Account, databaseID, oldId, sourceLogicalID, false)
			if err != nil {
				return err
			}
			if !covered {
				// A snapshot may own a retired branch in another database.
				// K keeps that branch's lineage stable while we publish.
				covered, err = c.alterHasHistoricalLogicalBranch(component, componentIDs)
				if err != nil {
					return err
				}
			}
			// A historical owner of an older generation may use its old name.
			// Extend a live component and leave expiry to the gated compactor.
			preserve := covered || component.SubtreeHasLiveNode(oldId)
			publicationPlan = alterDataBranchLineagePlan{
				enabled: preserve, preserveHistoricalSource: covered, cloneTS: publicationCopyTS,
			}
		}
		// A branch or historical owner can appear during the unlocked copy.
		// Its edge must describe the same source data as the replica.
		if validationTS := alterCopyValidationTS(copyReadTS, publicationPlan); !sourceChanged && validationTS != copyReadTS {
			sourceChanged, err = c.alterCopySourceChangedSinceCopy(originRel, validationTS)
			if err != nil {
				return c.alterCopyPostPublicationRetryConflict(err)
			}
			if sourceChanged && !c.isLifecycleRC() {
				return c.alterCopyPostPublicationConflict("source data changed after the lineage snapshot")
			}
		}
		if err = validateAlterDataBranchLineageColumnReplacement(qry, publicationPlan); err != nil {
			return err
		}
		if sourceChanged {
			publicationPlan.cloneTS = publicationCopyTS
			publicationPlan.fixedCopyTS = publicationPlan.enabled &&
				shouldUseFixedAlterCopySnapshot(true, txnHasWorkspaceHistory)
			if publicationPlan.enabled {
				// Move the physical lineage cut past all commits visible at the
				// locked frontier. This also covers copies that read workspace data.
				publicationPlan.cloneTS, err = c.advanceAlterDataBranchLineageSnapshot()
				if err != nil {
					return err
				}
			}
		}
		lineagePlan = publicationPlan
		if sourceChanged {
			// This rebuild bypasses Compile.Run's ordinary retry arbitration.
			if retry := c.proc.GetSequenceRetryState(); retry != nil && retry.SetvalCommitted() {
				return c.alterCopyPostPublicationConflict("cannot rebuild after committed SETVAL")
			}
			// Dropping the replica, unlike statement rollback, rewinds neither
			// a local SETVAL nor its staged removal of the issued floor. The
			// fresh source may no longer contain the row that ran the default.
			if population.localSetval {
				return c.alterCopyPostPublicationConflict("cannot rebuild after transaction-local SETVAL")
			}
			refreshed := false
			if canRefresh && !lineagePlan.enabled && len(sourceForeignKeys) == 0 && len(sourceRefChildTbls) == 0 {
				frontier := types.TimestampToTS(lineageTxnOp.SnapshotTS())
				refreshed, err = c.refreshAlterCopyUpdates(qry, originRel, newRel, copyReadTS, frontier)
				if err != nil {
					return err
				}
				if refreshed {
					copyReadTS = frontier
				}
			}
			if !refreshed {
				// G and all source locks are held. Retire the entire stale private
				// generation and prepare once at the fresh frontier; never enter the
				// generic RC retry loop with retained publication locks.
				var authority []dropLifecycleAdmission
				if scopedCopy {
					authority = []dropLifecycleAdmission{scopedAlterCopyReceipt(dbName, copyTblName, newRel, c.proc.Ctx)}
				}
				if err := c.retireAlterCopyReplica(dbSource, dbName, copyTblName, newRel, oldId, cleanup, authority...); err != nil {
					return err
				}
				sourceTableDef = originRel.CopyTableDef(c.proc.Ctx)
				if err := prepareReplica(); err != nil {
					return err
				}
			}
			if scopedCopy {
				if err := c.validateScopedAlterCopyReplica(newRel, oldId, sourceDatabaseID, sourceLogicalID); err != nil {
					return err
				}
			}
			current, err := dbSource.Relation(c.proc.Ctx, tblName, nil)
			if err != nil {
				return err
			}
			if current.GetTableID(c.proc.Ctx) != oldId || current.GetTableDef(c.proc.Ctx).GetVersion() != sourceDefVersion {
				return c.alterCopyPostPublicationConflict("source definition changed during rebuild")
			}
			changed, err := c.alterCopySourceChangedSinceCopy(current, alterCopyValidationTS(copyReadTS, lineagePlan))
			if err != nil {
				return err
			}
			if changed {
				return c.alterCopyPostPublicationConflict("source data changed during rebuild")
			}
		}
	}

	newId := newRel.GetTableID(c.proc.Ctx)
	if !isTemp {
		if err := c.reconcileQueryPublicationRebuiltColumns(originRel.GetTableDef(c.proc.Ctx), newRel.GetTableDef(c.proc.Ctx), qry.ChangeTblColIdMap); err != nil {
			return err
		}
	}
	if scopedCopy && lineageCandidate {
		if lineagePlan.enabled {
			if err = c.lockBranchSnapshotNamesRC([]string{databranchutils.BranchSnapshotName(newId)}); err != nil {
				return err
			}
			if err = c.writeAlterDataBranchLineage(lineagePlan, component, oldId, newId, dbName, tblName); err != nil {
				return err
			}
		}
		if row, ok := component.Info[oldId]; ok && !row.Deleted {
			if err = c.markBranchRowsDeletedRC([]uint64{oldId}); err != nil {
				return err
			}
		}
	}
	if !scopedCopy {
		if err = c.preserveAlterDataBranchLineage(lineagePlan, oldId, newId, dbName, tblName); err != nil {
			return err
		}
	}

	if !scopedCopy && !isTemp && !plan2.IsFkBannedDatabase(qry.Database) {
		// Apply ALTER actions to the source rows first, then make those rows
		// follow the replacement relation. This preserves catalog-only forward
		// references and avoids exposing a half-renamed self reference.
		for _, sql := range qry.UpdateFkSqls {
			if err = c.runSql(sql); err != nil {
				return err
			}
		}
		// Keep each referencing child's stored ForeignKeyDef binding in step
		// with the catalog rows updated above, in this same DDL transaction,
		// so the durable constraint and the catalog binding commit together
		// (review 5691776262).
		if err = c.syncDurableForeignKeyIndexBindings(qry); err != nil {
			return err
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

	//6. drop original table.
	// ISCP jobs are dropped with the original table. PITR follows its replacement.
	// Internal SQL must quote identifiers: a legal db/table name may
	// contain an embedded backtick (issue #30550).
	dropSql := "drop table " + sqlquote.QualifiedIdent(dbName, tblName)
	if isTemp {
		dropSql = "drop temporary table " + sqlquote.QualifiedIdent(dbName, qry.TableDef.Name)
	}
	drop := func() error {
		opts := executor.StatementOption{}.WithIgnoreForeignKey().WithIgnorePublish()
		if !isTemp {
			opts = opts.WithReplacementTable(originRel.GetTableIdentity())
		}
		if scopedCopy {
			opts = opts.WithSkipDataBranchReclaim()
		}
		return c.runSqlWithOptions(
			dropSql,
			// ALTER TABLE COPY replaces the source table internally. It is not a
			// user-visible DROP TABLE, so keep table-level publications unchanged.
			opts,
		)
	}
	if !isTemp && c.isLifecycleRC() {
		// Broad G-X or certified scoped G-S and the source lock are held.
		// The synchronous DROP must not reacquire C or advance its snapshot.
		err = c.withDropLifecycle(sourceAdmission, drop)
	} else {
		err = drop()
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

	if isTemp {
		c.proc.GetSession().AddTempTable(dbName, qry.TableDef.Name, tblName)
	} else if err = c.rebindTablePitr(pitrDrop{oldId, sourceLogicalID, dbName, tblName}, newId); err != nil {
		return err
	}

	if !scopedCopy && !isTemp && !plan2.IsFkBannedDatabase(qry.Database) {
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

	newTableDef := newRel.CopyTableDef(c.proc.Ctx)
	//--------------------------------------------------------------------------------------------------------------
	{
		// 9. invoke reindex for the new table, if it contains ivf index.
		multiTableIndexes := make(map[string]*MultiTableIndex)
		unaffectedIndexProcessed := make(map[string]bool)
		extra := newRel.GetExtraInfo()
		id := newRel.GetTableID(c.proc.Ctx)

		// Shared plugin CompileContext for the ISCP (AlterCopyInitSQL) and idxcron
		// re-registration arms below — lazy-init, reused across loop iterations.
		var idxcronCctx *pluginCompileCtx
		for _, indexDef := range newTableDef.Indexes {

			// Do not use SkipIndexesCopy to choose the plugin path here. It is
			// computed from source indexes for regular/unique clone decisions.
			// Existing plugin indexes rebuild when their indexed columns changed;
			// newly added plugin indexes rebuild by explicit logical identity.

			if !indexDef.Unique && indexplugin.IsPluginAlgo(indexDef.IndexAlgo) {
				// vector (ivf/hnsw/cagra/ivfpq) or fulltext index

				if !isAlterRebuiltPluginIndex(indexDef, qry.AffectedCols, qry.Options.NewPluginIndexes) {
					// An unchanged source index was cloned by cloneUnaffectedIndexes.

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
							// The replacement table's hidden index tables may be empty: cloneUnaffectedIndexes
							// SKIPS the clone for a SkipWholeIndex async index and the CDC is registered from
							// ts=0. Ask the plugin how to seed it: an algo whose consumer rebuilds the whole
							// index from the ts=0 replay returns (false, "") — hnsw via RunHnsw, ivfflat
							// entries when it cloned centroids, classic row-based fulltext. An algo whose
							// consumer only appends an event
							// tail returns a REINDEX FORCE_SYNC InitSQL, run post-commit by the CDC's first
							// iteration: fulltext2 (#28837), and cagra/ivfpq (#29011), whose RunCuvs sync writes
							// tag=1 chunks only and never a tag=0 sub-index. Mirrors RestoreTable's
							// plugin-InitSQL dispatch.
							startFromNow, initSQL := false, ""
							if p, ok := indexplugin.Get(indexDef.IndexAlgo); ok {
								if idxcronCctx == nil {
									idxcronCctx = newPluginCompileCtx(s, c, id, extra, dbSource, qry.Database, newTableDef, nil)
								}
								startFromNow, initSQL, err = alterCopyCdcSeed(p.Compile(), idxcronCctx, indexDef.IndexName, newTableDef.Indexes)
								if err != nil {
									return err
								}
							}
							sinker_type := getSinkerTypeFromAlgo(indexDef.IndexAlgo)
							err = CreateIndexCdcTask(c, dbName, newTableDef.Name, newTableDef.TblId, indexDef.IndexName, sinker_type, startFromNow, initSQL, newTableDef)
							if err != nil {
								return err
							}

							logutil.Infof("ISCP register unaffected index db=%s, table=%s, index=%s", dbName, newTableDef.Name, indexDef.IndexName)
						}
					}

					{
						// idxcron — register the algorithm's scheduled
						// maintenance task via the plugin. Plugins
						// without IdxcronAction (HNSW and classic
						// fulltext today) are skipped.
						if p, ok := indexplugin.Get(indexDef.IndexAlgo); ok {
							d := p.Catalog().SyncDescriptor()
							if d.IdxcronAction != "" {
								if idxcronCctx == nil {
									idxcronCctx = newPluginCompileCtx(s, c, id, extra, dbSource, qry.Database, newTableDef, nil)
								}
								metadata, err := p.Compile().IdxcronMetadata(idxcronCctx)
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
		var aggCctx *pluginCompileCtx
		for _, multiTableIndex := range multiTableIndexes {

			if p, ok := indexplugin.Get(multiTableIndex.IndexAlgo); ok {
				if aggCctx == nil {
					aggCctx = newPluginCompileCtx(s, c, id, extra, dbSource, qry.Database, newTableDef, nil)
				}
				err = p.Compile().HandleCreateIndex(aggCctx, multiTableIndex.IndexDefs)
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

	// get and update the change mapping information of table colIds
	if err = updateNewTableColId(c, newRel, qry.ChangeTblColIdMap); err != nil {
		c.proc.Error(c.proc.Ctx, "get and update the change mapping information of table colIds for alter table",
			zap.String("origin tableName", qry.GetTableDef().Name),
			zap.String("copy table name", qry.CopyTableDef.Name),
			zap.Error(err))
		return err
	}
	if !scopedCopy {
		addedForeignKeys, err := collectAlterCopyAddedForeignKeys(
			c.proc.Ctx, qry, newTableDef,
		)
		if err != nil {
			return err
		}

		if err = c.finalizeAlterCopyForeignKeyState(
			qry, originRel, newRel,
			sourceForeignKeys, addedForeignKeys, sourceRefChildTbls,
			isTemp,
		); err != nil {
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
	// prepareReplica can run again after retiring an obsolete generation.
	// copiedRows is overwritten on each successful preparation, not summed.
	cleanup.copyRows = copiedRows
	cleanup.copyCompleted = true
	return nil
}

// alterCopyCdcSeed asks the plugin how to seed the CDC job of a copy-alter replacement
// index whose hidden tables were skipped by cloneUnaffectedIndexes: it collects the
// index's hidden-table defs, calls AlterCopyInitSQL, and applies the no-rebuild guard.
// An empty InitSQL means the consumer rebuilds from the ts=0 replay, so the tail MUST NOT
// arm from now (which would drop every pre-existing row). Mirrors RestoreInitSQL (ddl.go).
func alterCopyCdcSeed(hooks compileplugin.Hooks, cctx compileplugin.CompileContext, indexName string, indexes []*plan.IndexDef) (startFromNow bool, initSQL string, err error) {
	idxDefs := make(map[string]*plan.IndexDef)
	for _, d := range indexes {
		if d.IndexName == indexName {
			idxDefs[d.IndexAlgoTableType] = d
		}
	}
	startFromNow, initSQL, err = hooks.AlterCopyInitSQL(cctx, idxDefs)
	if err != nil {
		return false, "", err
	}
	if initSQL == "" {
		startFromNow = false
	}
	return startFromNow, initSQL, nil
}

func hasAlterAutoIncrementReset(actions []*plan.AlterTable_Action) bool {
	for _, action := range actions {
		if action != nil && action.GetAlterAutoIncrement() != nil {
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
	srcDef *plan.TableDef,
	copyDef *plan.TableDef,
	newRel engine.Relation,
	explicitReset bool,
	cleanup *alterAutoIncrementResetCleanup,
) error {
	if err := c.proc.Ctx.Err(); err != nil {
		return err
	}
	plannedAutoCols := incrservice.GetUserAutoColumnFromDef(copyDef)
	if len(plannedAutoCols) == 0 {
		return nil
	}
	if !engine.TxnSupportsAutoIncrEpochFence(c.proc.GetTxnOperator()) {
		return moerr.NewNotSupported(
			c.proc.Ctx,
			"AUTO_INCREMENT allocator reset requires epoch fencing on every TN service",
		)
	}
	// The planner copy definition can retain hidden source columns that are not
	// emitted into the temporary CREATE SQL. Use the created relation definition
	// so ColIndex matches mo_increment_columns for SetOffset.
	createdDef := newRel.GetTableDef(c.proc.Ctx)
	if createdDef == nil {
		return moerr.NewInternalError(c.proc.Ctx, "missing ALTER COPY table definition")
	}
	autoCols := incrservice.GetUserAutoColumnFromDef(createdDef)
	plannedNames := make(map[string]struct{}, len(plannedAutoCols))
	for _, col := range plannedAutoCols {
		plannedNames[strings.ToLower(col.ColName)] = struct{}{}
	}
	for _, col := range autoCols {
		name := strings.ToLower(col.ColName)
		if _, ok := plannedNames[name]; !ok {
			return moerr.NewInternalErrorf(
				c.proc.Ctx,
				"unexpected AUTO_INCREMENT column %q on ALTER COPY table",
				col.ColName,
			)
		}
		delete(plannedNames, name)
	}
	if len(plannedNames) != 0 {
		return moerr.NewInternalError(c.proc.Ctx, "missing AUTO_INCREMENT column on ALTER COPY table")
	}

	sourceOffsets := make(map[string]uint64)
	sourceNames := mapCloneAutoIncrColumns(srcDef, copyDef, true)
	retainedNames := make(map[string]struct{}, len(sourceNames))
	for _, name := range sourceNames {
		retainedNames[name] = struct{}{}
	}
	// Ordinary COPY preserves the source allocator high-water mark because old
	// CN caches can still own reserved values. An explicit AUTO_INCREMENT reset
	// is epoch-fenced, so its contract intentionally replaces those reservations.
	if !explicitReset && len(sourceNames) > 0 {
		sql := fmt.Sprintf(
			"select col_index, offset from mo_catalog.mo_increment_columns where table_id = %d",
			srcDef.TblId,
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
						sourceOffsets[name] = offsets[i]
					}
				}
				return true
			})
		}()
	}

	tableID := newRel.GetTableID(c.proc.Ctx)
	svc := incrservice.GetAutoIncrementService(c.proc.GetService())
	epochReqs := make([]*api.AlterTableReq, 0, len(autoCols))
	for _, col := range autoCols {
		if err := c.proc.Ctx.Err(); err != nil {
			return err
		}
		colIdent := quoteAlterCopyIdentifier(col.ColName)
		// Keep MAX directly on the column so both the private copy and any
		// locked rebuild can use block extrema. Clamp the single result, not
		// every row. Empty and all-negative copies start at zero.
		maxSQL := fmt.Sprintf(
			"select case when max(%[1]s) > 0 then cast(max(%[1]s) as unsigned) else cast(0 as unsigned) end from %[2]s",
			colIdent,
			quoteAlterCopyTableName(dbName, copyDef.Name),
		)
		result, err := c.runSqlWithResultAndOptions(
			maxSQL,
			NoAccountId,
			executor.StatementOption{}.WithDisableLog(),
		)
		if err != nil {
			result.Close()
			return err
		}
		var copiedMax uint64
		func() {
			defer result.Close()
			result.ReadRows(func(rows int, cols []*vector.Vector) bool {
				if rows > 0 && len(cols) > 0 && !cols[0].IsNull(0) {
					copiedMax = executor.GetFixedRows[uint64](cols[0])[0]
				}
				return false
			})
		}()

		name := strings.ToLower(col.ColName)
		_, retained := retainedNames[name]
		// A fresh empty column keeps its session-independent CREATE initialization.
		// Only copied data, retained allocator state, or an explicit DDL request
		// requires reconciliation.
		if !explicitReset && !retained && copyDef.AutoIncrOffset == 0 && copiedMax == 0 {
			continue
		}
		effectiveOffset := max(copyDef.AutoIncrOffset, copiedMax)
		if !explicitReset {
			effectiveOffset = max(effectiveOffset, sourceOffsets[name])
		}
		if err := incrservice.ValidateAutoColumnOffset(
			c.proc.Ctx,
			types.MustTypeFromPlan(createdDef.Cols[col.ColIndex].Typ),
			effectiveOffset,
		); err != nil {
			return err
		}
		if err := svc.SetOffset(
			incrservice.WithAutoIDCachePolicy(c.proc.Ctx, createdDef.TblId, createdDef.AutoIdCache),
			tableID,
			col.ColIndex,
			col.ColName,
			effectiveOffset,
			c.proc.GetTxnOperator(),
		); err != nil {
			return err
		}
		cleanup.track(tableID)
		epochReqs = append(epochReqs, api.NewUpdateAutoIncrementReq(
			0,
			tableID,
			effectiveOffset,
			0,
		))
	}
	if err := c.proc.Ctx.Err(); err != nil {
		return err
	}
	if len(epochReqs) == 0 {
		return nil
	}
	// SetOffset publishes the next allocator generation. Publish the matching
	// catalog generation on the COPY replacement before it becomes visible, so
	// the next implicit insert does not observe a stale table definition.
	databaseID := newRel.GetDBID(c.proc.Ctx)
	for _, req := range epochReqs {
		req.DbId = databaseID
	}
	return newRel.AlterTable(c.proc.Ctx, nil, epochReqs)
}

// ErrSequenceRenameInTxn lets the frontend discard a transaction opened
// solely for the rejected rename without aborting an existing transaction.
var ErrSequenceRenameInTxn = moerr.NewNotSupportedNoCtx("ALTER TABLE RENAME in an active transaction")

// Use the relation bound by this execution attempt and the options of its
// actual transaction, including when a nested CALL borrows the operator.
func checkSequenceRenameTxn(ctx context.Context, op client.TxnOperator, rel engine.Relation) error {
	def := rel.GetTableDef(ctx)
	if def == nil {
		return moerr.NewTxnNeedRetryWithDefChanged(ctx)
	}
	if def.TableType == catalog.SystemSequenceRel {
		opts := op.TxnOptions()
		if isExplicitAlterTxn(opts.GetByBegin(), opts.GetAutocommit()) {
			return ErrSequenceRenameInTxn
		}
	}
	return nil
}

func alterTableHasRename(qry *plan.AlterTable) bool {
	if qry == nil {
		return false
	}
	for _, action := range qry.Actions {
		if action == nil {
			continue
		}
		name := action.GetAlterName()
		if name != nil && name.OldName != name.NewName {
			return true
		}
	}
	return false
}

func isClusterTableRename(qry *plan.AlterTable) bool {
	return alterTableHasRename(qry) && qry.GetIsClusterTable()
}

// checkRoleRuleRenameAdmission closes the gap between role rewrite rules and
// relation renames. Rule SQL can read relations other than the ON TABLE target,
// and mo_role_rule stores no dependency object ids. Until rename dependencies
// can be resolved reliably for persisted SQL, any existing rule blocks table
// renames.
type roleRuleRenameAdmissionHooks struct {
	lockRoleRules      func(context.Context) error
	acquireReadBarrier func(context.Context) (timestamp.Timestamp, error)
	currentSnapshot    func() timestamp.Timestamp
	updateSnapshot     func(context.Context, timestamp.Timestamp) error
	hasRoleRules       func(context.Context) (bool, error)
}

func checkRoleRuleRenameAdmission(c *Compile, qry *plan.AlterTable) error {
	return checkRoleRuleRenameAdmissionBatch(c, []*plan.AlterTable{qry})
}

func checkRoleRuleRenameAdmissionBatch(c *Compile, qrys []*plan.AlterTable) error {
	hasRename := false
	for _, qry := range qrys {
		if !alterTableHasRename(qry) {
			continue
		}
		if qry.GetTableDef().GetIsTemporary() {
			continue
		}
		hasRename = true
		if isClusterTableRename(qry) {
			return moerr.NewNotSupported(
				c.proc.Ctx,
				"renaming a cluster table while role rewrite rules may exist is not supported",
			)
		}
	}
	if !hasRename {
		return nil
	}
	txnOp := c.proc.GetTxnOperator()
	return checkRoleRuleRenameAdmissionWithHooks(
		c.proc.Ctx,
		qrys,
		txnOp.Txn().IsPessimistic(),
		txnOp.Txn().IsRCIsolation(),
		roleRuleRenameAdmissionHooks{
			lockRoleRules: func(ctx context.Context) error {
				return lockRoleRuleLifecycleTable(ctx, c.e, c.proc)
			},
			acquireReadBarrier: func(ctx context.Context) (timestamp.Timestamp, error) {
				barrier, ok := getLogtailReadBarrier(c.e)
				if !ok {
					return timestamp.Timestamp{}, moerr.NewNotSupported(
						ctx,
						"table rename is not supported without a logtail read barrier",
					)
				}
				return barrier.AcquireLogtailReadBarrier(ctx)
			},
			currentSnapshot: txnOp.SnapshotTS,
			updateSnapshot:  txnOp.UpdateSnapshot,
			hasRoleRules: func(ctx context.Context) (bool, error) {
				res, err := c.runSqlWithResultAndOptions(
					fmt.Sprintf(
						"select 1 from %s.%s limit 1",
						catalog.MO_CATALOG,
						catalog.MO_ROLE_RULE,
					),
					NoAccountId,
					executor.StatementOption{}.WithDisableLog(),
				)
				if err != nil {
					return false, err
				}
				defer res.Close()

				for _, bat := range res.Batches {
					if bat == nil || bat.RowCount() == 0 {
						continue
					}
					return true, nil
				}
				return false, nil
			},
		},
	)
}

func checkRoleRuleRenameAdmissionWithHooks(
	ctx context.Context,
	qrys []*plan.AlterTable,
	isPessimistic bool,
	isReadCommitted bool,
	hooks roleRuleRenameAdmissionHooks,
) error {
	hasRename := false
	for _, qry := range qrys {
		if !alterTableHasRename(qry) {
			continue
		}
		if qry.GetTableDef().GetIsTemporary() {
			continue
		}
		hasRename = true
		if isClusterTableRename(qry) {
			return moerr.NewNotSupported(
				ctx,
				"renaming a cluster table while role rewrite rules may exist is not supported",
			)
		}
	}
	if !hasRename {
		return nil
	}
	// Non-RC transactions cannot prove role-rule absence against concurrent
	// writers, so fail closed before consulting their potentially stale snapshot.
	if !isPessimistic || !isReadCommitted {
		return moerr.NewNotSupported(
			ctx,
			"table rename is not supported outside pessimistic read-committed transactions",
		)
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if hooks.lockRoleRules == nil || hooks.acquireReadBarrier == nil ||
		hooks.currentSnapshot == nil || hooks.updateSnapshot == nil || hooks.hasRoleRules == nil {
		return moerr.NewInternalError(ctx, "incomplete role-rule rename admission hooks")
	}
	if err := hooks.lockRoleRules(ctx); err != nil {
		return err
	}
	if err := advanceRoleRuleLifecycleSnapshot(ctx, roleRuleLifecycleSnapshotHooks{
		acquireReadBarrier: hooks.acquireReadBarrier,
		currentSnapshot:    hooks.currentSnapshot,
		updateSnapshot:     hooks.updateSnapshot,
	}); err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	roleRulesExist, err := hooks.hasRoleRules(ctx)
	if err != nil {
		return err
	}
	if roleRulesExist {
		return moerr.NewNotSupported(
			ctx,
			"renaming a table while any role rewrite rules exist is not supported; drop all rules first",
		)
	}
	return nil
}

func (s *Scope) AlterTable(c *Compile) (err error) {
	if s.ScopeAnalyzer == nil {
		s.ScopeAnalyzer = NewScopeAnalyzer()
	}
	s.ScopeAnalyzer.Start()
	defer s.ScopeAnalyzer.Stop()
	cleanup := newAlterAutoIncrementResetCleanup(c)
	defer cleanup.finish(&err)

	qry := s.Plan.GetDdl().GetAlterTable()
	if !s.roleRuleRenameAdmissionChecked {
		if err = checkRoleRuleRenameAdmission(c, qry); err != nil {
			return err
		}
	}

	// Check if target table is a CCPR shared table (from publication)
	if c.shouldBlockCCPRReadOnly(qry.TableDef) {
		return moerr.NewCCPRReadOnly(c.proc.Ctx)
	}

	finishRenamedEvolved := func(alterErr error) error {
		if alterErr != nil || s.renamedEvolvedTarget == nil {
			return alterErr
		}
		if s.renamedEvolvedBatch != nil {
			upsertRenamedEvolvedTarget(s.renamedEvolvedBatch, *s.renamedEvolvedTarget)
			return nil
		}
		return checkRenamedEvolvedTargets(c, []SchemaEvolutionTarget{*s.renamedEvolvedTarget})
	}

	ps := c.proc.GetPartitionService()
	if !ps.Enabled() ||
		!features.IsPartitioned(qry.TableDef.FeatureFlag) {
		return finishRenamedEvolved(s.doAlterTable(c, cleanup))
	}

	if qry.AlterPartition == nil {
		switch qry.AlgorithmType {
		case plan.AlterTable_COPY:
			return finishRenamedEvolved(s.doAlterTable(c, cleanup))
		default:
			// alter primary table
			if err := s.doAlterTable(c, cleanup); err != nil {
				return err
			}

			// alter all partition tables
			if qry.RawSQL == "" {
				for _, ac := range qry.Actions {
					if _, ok := ac.Action.(*plan.AlterTable_Action_AlterName); ok {
						value := ac.Action.(*plan.AlterTable_Action_AlterName)
						return finishRenamedEvolved(ps.Rename(
							c.proc.Ctx,
							qry.TableDef.TblId,
							value.AlterName.OldName,
							value.AlterName.NewName,
							c.proc.GetTxnOperator(),
						))
					}
				}

				panic("missing RawSQL for alter partition tables")
			}

			metadata, err := ps.GetPartitionMetadata(
				c.proc.Ctx,
				qry.TableDef.TblId,
				c.proc.Base.TxnOperator,
			)
			if err != nil {
				return err
			}

			st, err := parsers.ParseOne(
				c.proc.Ctx,
				dialect.MYSQL,
				qry.RawSQL,
				c.getLower(),
			)
			if err != nil {
				// Propagate the original parse error instead of dropping
				// it and asserting the statement type downstream.
				return err
			}
			alterPartitionStmt, ok := st.(*tree.AlterTable)
			if !ok {
				return moerr.NewParseError(c.proc.Ctx,
					fmt.Sprintf("not an ALTER TABLE statement: %s", qry.RawSQL))
			}
			return finishRenamedEvolved(c.alterPartitionTables(
				alterPartitionStmt,
				metadata.Partitions,
				hasAlterAutoIncrementReset(qry.Actions),
				cleanup,
			))
		}
	}

	switch qry.AlterPartition.AlterType {
	case plan.AlterPartitionType_AddPartitionTables:
		// Concurrent index DDL reads the partition list under the parent's
		// definition lock. Hold the same lock before reading the parent schema
		// and publishing the new children, so either operation sees the other.
		dbName, _, parent, err := c.e.GetRelationById(c.proc.Ctx, c.proc.GetTxnOperator(), qry.TableDef.TblId)
		if err != nil {
			return err
		}
		if err := lockTable(c.proc.Ctx, c.e, c.proc, parent, dbName, true); err != nil {
			return err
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

		return ps.AddPartitions(
			c.proc.Ctx,
			qry.TableDef.TblId,
			stmt.(*tree.AlterTable).PartitionOption.(*tree.AlterPartitionAddPartitionClause).Partitions,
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
		stmt, _ := parsers.ParseOne(
			c.proc.Ctx,
			dialect.MYSQL,
			qry.RawSQL,
			c.getLower(),
		)
		var partitions []string
		names := stmt.(*tree.AlterTable).PartitionOption.(*tree.AlterPartitionTruncatePartitionClause).PartitionNames
		for _, p := range names {
			partitions = append(partitions, p.String())
		}

		return ps.TruncatePartitions(
			c.proc.Ctx,
			qry.TableDef.TblId,
			partitions,
			c.proc.GetTxnOperator(),
		)
	case plan.AlterPartitionType_RedefinePartitionTables:
		txnOp := c.proc.GetTxnOperator()
		lifecycleAdmitted := !c.disableLock && c.isLifecycleRC()
		if lifecycleAdmitted {
			// Enter C/G/D before taking the source definition lock. Admission
			// resolves the source again at the applied frontier and checks its ID.
			if _, _, err := c.admitBroadTableLifecycleRC(qry.Database, qry.TableDef.Name, qry.TableDef.TblId); err != nil {
				if moerr.IsMoErrCode(err, moerr.ErrTxnNeedRetry) {
					return moerr.NewTxnNeedRetryWithDefChanged(c.proc.Ctx)
				}
				return err
			}
		}
		if !c.disableLock && txnOp.Txn().IsPessimistic() {
			if !lifecycleAdmitted {
				// SI must acquire the lineage owner before the source lock too.
				if err := c.lockDataBranchLineageOwnerLifecyclePessimistic(); err != nil {
					return err
				}
			}
			if err := c.lockPartitionRedefinition(qry); err != nil {
				if moerr.IsMoErrCode(err, moerr.ErrTxnNeedRetry) {
					// Replan against the partition count and identity after a concurrent DDL.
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
		alter, ok := stmt.(*tree.AlterTable)
		if !ok {
			return moerr.NewInternalError(c.proc.Ctx, "invalid partition redefinition statement")
		}
		clause, ok := alter.PartitionOption.(*tree.AlterPartitionRedefinePartitionClause)
		if !ok || clause.PartitionOption == nil {
			return moerr.NewInternalError(c.proc.Ctx, "missing partition redefinition option")
		}

		oldID := qry.TableDef.TblId
		// The source is locked before the copy, unlike ALTER COPY's private
		// preparation. Bind the lineage edge to this locked copy frontier.
		cloneTS := txnOp.SnapshotTS().PhysicalTime
		advanced := shouldAdvanceAlterDataBranchLineageSnapshot(txnOp.Txn().IsPessimistic(), txnOp.Txn().IsRCIsolation())
		if advanced {
			if cloneTS, err = c.advanceAlterDataBranchLineageSnapshot(); err != nil {
				return err
			}
		}
		source, err := colexec.GetNewRelation(c.e, qry.Database, qry.TableDef.Name, txnOp, c.proc.Ctx)
		if err != nil {
			return err
		}
		if source.GetTableID(c.proc.Ctx) != oldID {
			return moerr.NewTxnNeedRetryWithDefChanged(c.proc.Ctx)
		}
		logicalID := source.GetTableIdentity().LogicalID
		databaseID := source.GetDBID(c.proc.Ctx)
		hasWorkspaceHistory := alterCopyHasWorkspaceHistory(txnOp, c.getHaveDDL())
		if txnOp.Txn().IsPessimistic() {
			if err = c.lockDataBranchLineageOwnerLifecycle(); err != nil {
				return err
			}
		} else {
			// Optimistic partition resize already supports SI. Use the same
			// transactional write barrier as optimistic branch/snapshot creation.
			if err = databranchutils.LockLineageOwnerLifecycle(func(sql string) error {
				return c.runSqlWithAccountId(sql, int32(catalog.System_Account))
			}); err != nil {
				return err
			}
		}
		lineage, err := c.prepareAlterDataBranchLineage(oldID, logicalID, databaseID, "ALTER")
		if err != nil {
			return err
		}
		lineage, err = c.completeAlterDataBranchLineagePlan(lineage, oldID, logicalID, databaseID)
		if err != nil {
			return err
		}
		lineage.cloneTS = cloneTS
		lineage.fixedCopyTS = lineage.enabled && shouldUseFixedAlterCopySnapshot(advanced, hasWorkspaceHistory)
		transition := partitionservice.RedefinitionOptions{}
		if lineage.fixedCopyTS {
			transition.CopySnapshot = lineage.cloneTS
		}
		var replacementID uint64
		transition.BeforeDrop = func(sourceID, newID uint64) error {
			if sourceID != oldID || newID == 0 || newID == oldID {
				return moerr.NewTxnNeedRetryWithDefChanged(c.proc.Ctx)
			}
			if lineage.enabled {
				changed, err := c.alterCopySourceChangedSinceCopy(source, types.BuildTS(lineage.cloneTS, 0))
				if err != nil {
					return err
				}
				if changed {
					return c.alterCopyPostPublicationConflict("partition source data changed during rebuild")
				}
			}
			if err := c.preserveAlterDataBranchLineage(lineage, oldID, newID, qry.Database, qry.TableDef.Name); err != nil {
				return err
			}
			if err := c.reclaimAndCompactBranchProtectSnapshots([]uint64{oldID}); err != nil {
				return err
			}
			replacementID = newID
			return nil
		}
		redefine := func() error {
			return ps.Redefine(c.proc.Ctx, oldID, clause.PartitionOption, txnOp, transition)
		}
		if lifecycleAdmitted {
			// All internal CREATE/DROP statements borrow the broad gate from
			// this transaction, including DROP of its old partition children.
			err = c.withDropLifecycle(dropLifecycleAdmission{}, redefine)
		} else {
			err = redefine()
		}
		if err != nil {
			return err
		}
		if replacementID == 0 {
			return moerr.NewInternalError(c.proc.Ctx, "missing partition replacement identity")
		}
		if len(incrservice.GetUserAutoColumnFromDef(qry.TableDef)) != 0 {
			cleanup.track(replacementID)
		}
		return c.rebindTablePitr(pitrDrop{oldID, logicalID, qry.Database, qry.TableDef.Name}, replacementID)
	}
	return moerr.NewInternalError(c.proc.Ctx, "unsupported alter partition type")
}

// lockPartitionRedefinition uses the ALTER COPY lock order before rebuilding the table.
func (c *Compile) lockPartitionRedefinition(qry *plan.AlterTable) error {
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

func (c *Compile) alterPartitionTables(
	stmt *tree.AlterTable,
	partitions []partition.Partition,
	trackAutoIncrementReset bool,
	cleanup *alterAutoIncrementResetCleanup,
) error {
	table := stmt.Table
	stmt.PartitionOption = nil
	for _, p := range partitions {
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
		if trackAutoIncrementReset {
			cleanup.track(p.PartitionID)
		}
	}
	return nil
}

func (s *Scope) doAlterTable(c *Compile, cleanup *alterAutoIncrementResetCleanup) (err error) {
	qry := s.Plan.GetDdl().GetAlterTable()
	oldRelationID := qry.GetTableDef().GetTblId()
	oldLogicalID := qry.GetTableDef().GetLogicalId()

	if qry.AlgorithmType == plan.AlterTable_COPY {
		// COPY ALTER transfers mo_foreign_keys around the source-table drop,
		// so its catalog statements are executed inside AlterTableCopy.
		err = s.alterTableCopy(c, cleanup)
	} else if qry.AlgorithmType == plan.AlterTable_INSTANT && len(qry.Actions) > 0 && qry.Actions[0].GetAddColumn() != nil {
		err = c.alterTableInstantAdd(qry)
	} else {
		err = s.alterTableInplace(c, cleanup)
	}
	if err != nil {
		return err
	}

	if qry.TableDef.IsTemporary {
		return nil
	}

	if qry.AlgorithmType != plan.AlterTable_COPY && !plan2.IsFkBannedDatabase(qry.Database) {
		//update the mo_foreign_keys
		for _, sql := range qry.UpdateFkSqls {
			err = c.runSql(sql)
			if err != nil {
				return err
			}
		}
		// Same-transaction durable alignment of every referencing child's
		// stored binding (review 5691776262).
		if err = c.syncDurableForeignKeyIndexBindings(qry); err != nil {
			return err
		}
	}
	databaseName := qry.Database
	if databaseName == "" {
		databaseName = c.db
	}
	if qry.AlgorithmType != plan.AlterTable_COPY {
		changesViewMetadata := false
		var renamedTo string
		for _, action := range qry.Actions {
			if action.GetAlterReplaceDef() != nil {
				changesViewMetadata = true
				break
			}
			if rename := action.GetAlterName(); rename != nil {
				renamedTo = rename.NewName
			}
		}
		if renamedTo != "" && c.proc.Base.IsFrontend {
			return c.enqueueViewsAfterRelationRemoval(
				databaseName, qry.GetTableDef().GetName(), qry.GetTableDef().GetDbId(),
				oldRelationID, oldLogicalID)
		}
		if !changesViewMetadata {
			return nil
		}
	}
	return c.refreshViewsAfterRelationMutation(
		databaseName, qry.GetTableDef().GetName(), oldRelationID, oldLogicalID)
}

func (s *Scope) RenameTable(c *Compile) (err error) {
	if s.ScopeAnalyzer == nil {
		s.ScopeAnalyzer = NewScopeAnalyzer()
	}
	s.ScopeAnalyzer.Start()
	defer s.ScopeAnalyzer.Stop()

	qry := s.Plan.GetDdl().GetRenameTable()
	if err = checkRoleRuleRenameAdmissionBatch(c, qry.AlterTables); err != nil {
		return err
	}
	var renamedEvolved []SchemaEvolutionTarget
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
		subScope.roleRuleRenameAdmissionChecked = true
		subScope.renamedEvolvedBatch = &renamedEvolved
		defer subScope.release()
		err = subScope.AlterTable(c)
		if err != nil {
			return err
		}
	}
	return checkRenamedEvolvedTargets(c, renamedEvolved)
}

func reconcileAlterCopyChildForeignKeyReferences(
	c *Compile,
	changeColDefMap map[uint64]*plan.ColDef,
	childTblIDs []uint64,
	oldParentTblId uint64,
	newParentTblId uint64,
) error {
	for _, childTblID := range uniqueNonZeroTableIDs(childTblIDs) {
		if err := updateTableForeignKeyColId(
			c,
			changeColDefMap,
			childTblID,
			oldParentTblId,
			newParentTblId,
		); err != nil {
			return err
		}
	}
	return nil
}

func snapshotAlterCopyForeignKeyState(
	ctx context.Context,
	sourceRel engine.Relation,
) ([]*plan.ForeignKeyDef, []uint64, error) {
	constraintDef, err := GetConstraintDef(ctx, sourceRel)
	if err != nil {
		return nil, nil, err
	}
	var foreignKeys []*plan.ForeignKeyDef
	for _, constraint := range constraintDef.Cts {
		switch definition := constraint.(type) {
		case *engine.ForeignKeyDef:
			for _, foreignKey := range definition.Fkeys {
				if foreignKey == nil {
					return nil, nil, moerr.NewInternalError(ctx, "nil foreign key definition in ALTER COPY source constraint")
				}
				foreignKeys = append(foreignKeys, plan2.DeepCopyFkey(foreignKey))
			}
		}
	}
	return foreignKeys, slices.Clone(canonicalRefChildTableIDs(constraintDef)), nil
}

func checkAlterCopyForeignKeyColumns(
	c *Compile,
	qry *plan.AlterTable,
	sourceTableDef *plan.TableDef,
	sourceForeignKeys []*plan.ForeignKeyDef,
	sourceRefChildTbls []uint64,
	oldTableID uint64,
	dbName, tableName string,
) error {
	affectedForeignKeyColumns, err := plan2.AlterCopyAffectedForeignKeyColumns(
		c.proc.Ctx, sourceTableDef, qry.CopyTableDef, qry.ChangeTblColIdMap,
	)
	if err != nil || len(affectedForeignKeyColumns) == 0 {
		return err
	}
	if err = checkAlterCopyForeignKeyColumnsForKeys(
		c.proc.Ctx, sourceForeignKeys, affectedForeignKeyColumns, false, "",
	); err != nil {
		return err
	}

	selfForeignKeys := make([]*plan.ForeignKeyDef, 0, len(sourceForeignKeys))
	for _, foreignKey := range sourceForeignKeys {
		if foreignKey != nil && (foreignKey.ForeignTbl == 0 || foreignKey.ForeignTbl == oldTableID) {
			selfForeignKeys = append(selfForeignKeys, foreignKey)
		}
	}
	if err = checkAlterCopyForeignKeyColumnsForKeys(
		c.proc.Ctx,
		selfForeignKeys,
		affectedForeignKeyColumns,
		true,
		dbName+"."+tableName,
	); err != nil {
		return err
	}

	for _, childTableID := range uniqueNonZeroTableIDs(sourceRefChildTbls) {
		if childTableID == oldTableID {
			// The source's live FK snapshot already covers both sides of a
			// self-reference, whether catalog metadata stores its sentinel as 0
			// or the current physical table ID.
			continue
		}
		childDBName, childTableName, childRel, getErr := c.e.GetRelationById(
			c.proc.Ctx, c.proc.GetTxnOperator(), childTableID,
		)
		if getErr != nil {
			return getErr
		}
		constraintDef, getErr := GetConstraintDef(c.proc.Ctx, childRel)
		if getErr != nil {
			return getErr
		}
		var incomingForeignKeys []*plan.ForeignKeyDef
		for _, constraint := range constraintDef.Cts {
			foreignKeyDef, ok := constraint.(*engine.ForeignKeyDef)
			if !ok {
				continue
			}
			for _, foreignKey := range foreignKeyDef.Fkeys {
				if foreignKey == nil {
					return moerr.NewInternalError(
						c.proc.Ctx, "nil foreign key definition in ALTER COPY child constraint",
					)
				}
				if foreignKey.ForeignTbl == oldTableID {
					incomingForeignKeys = append(incomingForeignKeys, foreignKey)
				}
			}
		}
		if childDBName == "" {
			childDBName = dbName
		}
		if err = checkAlterCopyForeignKeyColumnsForKeys(
			c.proc.Ctx,
			incomingForeignKeys,
			affectedForeignKeyColumns,
			true,
			childDBName+"."+childTableName,
		); err != nil {
			return err
		}
	}
	return nil
}

func checkAlterCopyForeignKeyColumnsForKeys(
	ctx context.Context,
	foreignKeys []*plan.ForeignKeyDef,
	affectedForeignKeyColumns map[uint64]string,
	foreignColumns bool,
	referencingTable string,
) error {
	for _, foreignKey := range foreignKeys {
		if foreignKey == nil {
			return moerr.NewInternalError(ctx, "nil foreign key definition in ALTER COPY")
		}
		if len(foreignKey.Cols) != len(foreignKey.ForeignCols) {
			return moerr.NewInternalErrorf(ctx,
				"foreign key %s has mismatched child and parent columns in ALTER COPY",
				foreignKey.Name,
			)
		}
		columnIDs := foreignKey.Cols
		if foreignColumns {
			columnIDs = foreignKey.ForeignCols
		}
		for _, columnID := range columnIDs {
			if columnName, affected := affectedForeignKeyColumns[columnID]; affected {
				if referencingTable == "" {
					return moerr.NewErrForeignKeyColumnCannotChange(ctx, columnName, foreignKey.Name)
				}
				return moerr.NewErrForeignKeyColumnCannotChangeChild(
					ctx, columnName, foreignKey.Name, referencingTable,
				)
			}
		}
	}
	return nil
}

// finalizeAlterCopyForeignKeyState runs a COPY statement's post-publication
// foreign-key reconciliation as one production boundary: first the
// snapshot-authoritative state restore onto the published replacement, then
// the same-transaction durable alignment of the replacement's own
// (self-referencing) stored binding with the mo_foreign_keys rows this
// statement updated. One error return covers both steps, so the DDL
// transaction rolls the catalog rebinding and the durable repair back
// together instead of publishing half of the change (review 5695003826).
func (c *Compile) finalizeAlterCopyForeignKeyState(
	qry *plan.AlterTable,
	originRel engine.Relation,
	newRel engine.Relation,
	sourceForeignKeys []*plan.ForeignKeyDef,
	addedForeignKeys []*plan.ForeignKeyDef,
	sourceRefChildTbls []uint64,
	isTemp bool,
) error {
	if err := applyAlterCopyForeignKeyState(
		c,
		newRel,
		sourceForeignKeys,
		addedForeignKeys,
		sourceRefChildTbls,
		qry.ChangeTblColIdMap,
		originRel.GetTableID(c.proc.Ctx),
		newRel.GetTableID(c.proc.Ctx),
	); err != nil {
		c.proc.Error(c.proc.Ctx, "restore and reconcile foreign keys for alter table copy",
			zap.String("origin tableName", qry.GetTableDef().Name),
			zap.String("copy table name", qry.CopyTableDef.Name),
			zap.Error(err))
		return err
	}
	// The restore above republished the pre-transition snapshot, whose
	// self-referencing binding still names the removed key. Align the
	// published relation's stored ForeignKeyDef with the mo_foreign_keys
	// rows this statement updated (those rows were already renamed back to
	// the original table name), in the same DDL transaction: the catalog
	// rebind and the durable constraint commit together immediately,
	// without waiting for any later re-materialization (review 5695003826).
	if !isTemp && !plan2.IsFkBannedDatabase(qry.Database) && len(qry.GetUpdateFkSqls()) > 0 {
		if err := c.syncChildDurableForeignKeyIndexBinding(newRel.GetTableID(c.proc.Ctx)); err != nil {
			c.proc.Error(c.proc.Ctx, "align self-referencing durable fk binding for alter table copy",
				zap.String("origin tableName", qry.GetTableDef().Name),
				zap.String("copy table name", qry.CopyTableDef.Name),
				zap.Error(err))
			return err
		}
	}
	return nil
}

func applyAlterCopyForeignKeyState(
	c *Compile,
	replacementRel engine.Relation,
	sourceForeignKeys []*plan.ForeignKeyDef,
	addedForeignKeys []*plan.ForeignKeyDef,
	sourceRefChildTbls []uint64,
	changeColDefMap map[uint64]*plan.ColDef,
	oldTableID uint64,
	newTableID uint64,
) error {
	replacementForeignKeys, replacementRefChildTbls, err := remapAlterCopyForeignKeyState(
		c.proc.Ctx,
		sourceForeignKeys,
		sourceRefChildTbls,
		changeColDefMap,
		oldTableID,
	)
	if err != nil {
		return err
	}
	replacementForeignKeys, replacementRefChildTbls, err = mergeAlterCopyAddedForeignKeys(
		c.proc.Ctx,
		replacementForeignKeys,
		replacementRefChildTbls,
		addedForeignKeys,
	)
	if err != nil {
		return err
	}

	// The live source relation is authoritative for preexisting relationships;
	// merge only the constraints introduced by this statement. Replace both
	// constraint sets together so the planned temporary definition cannot
	// resurrect stale state.
	if err = restoreAlterCopyForeignKeyState(
		c.proc.Ctx, replacementRel, replacementForeignKeys, replacementRefChildTbls,
	); err != nil {
		return err
	}
	if err = reconcileAlterCopyChildForeignKeyReferences(
		c, changeColDefMap, replacementRefChildTbls, oldTableID, newTableID,
	); err != nil {
		return err
	}
	return reconcileAlterCopyParentForeignKeyReferences(
		c, replacementForeignKeys, oldTableID, newTableID,
	)
}

func collectAlterCopyAddedForeignKeys(
	ctx context.Context,
	qry *plan.AlterTable,
	replacementTableDef *plan.TableDef,
) ([]*plan.ForeignKeyDef, error) {
	if qry == nil || replacementTableDef == nil {
		return nil, nil
	}

	replacementForeignKeys := make(map[string]*plan.ForeignKeyDef, len(replacementTableDef.Fkeys))
	for _, foreignKey := range replacementTableDef.Fkeys {
		if foreignKey == nil {
			return nil, moerr.NewInternalError(ctx,
				"nil foreign key definition in ALTER COPY replacement")
		}
		replacementForeignKeys[strings.ToLower(foreignKey.Name)] = foreignKey
	}

	result := make([]*plan.ForeignKeyDef, 0, len(qry.Actions))
	for _, action := range qry.Actions {
		if action == nil || action.GetAddFk() == nil {
			continue
		}
		addForeignKey := action.GetAddFk()
		if addForeignKey.Fkey == nil {
			return nil, moerr.NewInternalError(ctx,
				"nil foreign key definition in ALTER COPY action")
		}
		foreignKey, exists := replacementForeignKeys[strings.ToLower(addForeignKey.Fkey.Name)]
		if !exists {
			return nil, moerr.NewInternalErrorf(ctx,
				"foreign key %s was not created by ALTER COPY",
				addForeignKey.Fkey.Name,
			)
		}
		// The recreated relation supplies the remapped physical table/column IDs.
		// Its SHOW-generated DDL spells out every reference action, however, so
		// rebinding it cannot distinguish an omitted action from an explicit
		// NO ACTION. Preserve that semantic origin from the user ALTER action.
		collected := plan2.DeepCopyFkey(foreignKey)
		collected.OnDeleteOrigin = addForeignKey.Fkey.OnDeleteOrigin
		collected.OnUpdateOrigin = addForeignKey.Fkey.OnUpdateOrigin
		result = append(result, collected)
	}
	return result, nil
}

func mergeAlterCopyAddedForeignKeys(
	ctx context.Context,
	sourceForeignKeys []*plan.ForeignKeyDef,
	sourceRefChildTbls []uint64,
	addedForeignKeys []*plan.ForeignKeyDef,
) ([]*plan.ForeignKeyDef, []uint64, error) {
	foreignKeys := make([]*plan.ForeignKeyDef, 0, len(sourceForeignKeys)+len(addedForeignKeys))
	foreignKeys = append(foreignKeys, sourceForeignKeys...)
	seenNames := make(map[string]struct{}, len(foreignKeys)+len(addedForeignKeys))
	for _, foreignKey := range foreignKeys {
		if foreignKey == nil {
			return nil, nil, moerr.NewInternalError(ctx,
				"nil foreign key definition in ALTER COPY")
		}
		seenNames[strings.ToLower(foreignKey.Name)] = struct{}{}
	}
	addedSelfReference := false
	for _, foreignKey := range addedForeignKeys {
		if foreignKey == nil {
			return nil, nil, moerr.NewInternalError(ctx,
				"nil added foreign key definition in ALTER COPY")
		}
		nameKey := strings.ToLower(foreignKey.Name)
		if _, exists := seenNames[nameKey]; exists {
			return nil, nil, moerr.NewInternalErrorf(ctx,
				"duplicate foreign key %s in ALTER COPY", foreignKey.Name)
		}
		seenNames[nameKey] = struct{}{}
		addedSelfReference = addedSelfReference || foreignKey.ForeignTbl == 0
		foreignKeys = append(foreignKeys, plan2.DeepCopyFkey(foreignKey))
	}

	refChildTbls := slices.Clone(sourceRefChildTbls)
	if addedSelfReference && !slices.Contains(refChildTbls, uint64(0)) {
		refChildTbls = append(refChildTbls, 0)
	}
	return foreignKeys, refChildTbls, nil
}

func remapAlterCopyForeignKeyState(
	ctx context.Context,
	sourceForeignKeys []*plan.ForeignKeyDef,
	sourceRefChildTbls []uint64,
	changeColDefMap map[uint64]*plan.ColDef,
	oldTableID uint64,
) ([]*plan.ForeignKeyDef, []uint64, error) {
	result := make([]*plan.ForeignKeyDef, len(sourceForeignKeys))
	hasSelfReference := false
	for i, sourceForeignKey := range sourceForeignKeys {
		if sourceForeignKey == nil {
			return nil, nil, moerr.NewInternalError(ctx, "nil foreign key definition in ALTER COPY")
		}
		foreignKey := plan2.DeepCopyFkey(sourceForeignKey)
		for j, oldColumnID := range foreignKey.Cols {
			newColumn, ok := changeColDefMap[oldColumnID]
			if !ok {
				return nil, nil, moerr.NewInternalErrorf(ctx,
					"foreign key %s child column %d was not retained by ALTER COPY",
					foreignKey.Name, oldColumnID)
			}
			foreignKey.Cols[j] = newColumn.ColId
		}

		selfReference := foreignKey.ForeignTbl == 0 || foreignKey.ForeignTbl == oldTableID
		if selfReference {
			hasSelfReference = true
			for j, oldColumnID := range foreignKey.ForeignCols {
				newColumn, ok := changeColDefMap[oldColumnID]
				if !ok {
					return nil, nil, moerr.NewInternalErrorf(ctx,
						"foreign key %s parent column %d was not retained by ALTER COPY",
						foreignKey.Name, oldColumnID)
				}
				foreignKey.ForeignCols[j] = newColumn.ColId
			}
			// Zero is the durable self-reference sentinel. Keeping a physical table
			// generation here would make the replacement relation look like an
			// external parent during reconciliation.
			foreignKey.ForeignTbl = 0
		}
		result[i] = foreignKey
	}

	refChildTbls := make([]uint64, 0, len(sourceRefChildTbls)+1)
	seen := make(map[uint64]struct{}, len(sourceRefChildTbls)+1)
	for _, childTableID := range sourceRefChildTbls {
		if childTableID == oldTableID {
			childTableID = 0
		}
		if _, exists := seen[childTableID]; exists {
			continue
		}
		seen[childTableID] = struct{}{}
		refChildTbls = append(refChildTbls, childTableID)
	}
	if hasSelfReference {
		if _, exists := seen[0]; !exists {
			refChildTbls = append(refChildTbls, 0)
		}
	}
	return result, refChildTbls, nil
}

func restoreAlterCopyForeignKeyState(
	ctx context.Context,
	replacementRel engine.Relation,
	foreignKeys []*plan.ForeignKeyDef,
	refChildTbls []uint64,
) error {
	constraintDef, err := GetConstraintDef(ctx, replacementRel)
	if err != nil {
		return err
	}
	constraintDef, err = MakeNewCreateConstraint(constraintDef, &engine.ForeignKeyDef{Fkeys: foreignKeys})
	if err != nil {
		return err
	}
	setRefChildTableIDs(constraintDef, refChildTbls)
	return replacementRel.UpdateConstraint(ctx, constraintDef)
}

// updateTableForeignKeyColId updates one child relation only when it still
// references the replaced parent relation.
func updateTableForeignKeyColId(
	c *Compile,
	changeColDefMap map[uint64]*plan.ColDef,
	childTblID uint64,
	oldParentTblId uint64,
	newParentTblId uint64,
) error {
	_, _, childRel, err := c.e.GetRelationById(c.proc.Ctx, c.proc.GetTxnOperator(), childTblID)
	if err != nil {
		return err
	}
	oldCt, err := GetConstraintDef(c.proc.Ctx, childRel)
	if err != nil {
		return err
	}
	changed, err := rewriteForeignKeyReferencesForAlterCopy(
		c.proc.Ctx,
		oldCt,
		changeColDefMap,
		oldParentTblId,
		newParentTblId,
	)
	if err != nil {
		return err
	}
	if !changed {
		return nil
	}
	return childRel.UpdateConstraint(c.proc.Ctx, oldCt)
}

func rewriteForeignKeyReferencesForAlterCopy(
	ctx context.Context,
	constraintDef *engine.ConstraintDef,
	changeColDefMap map[uint64]*plan.ColDef,
	oldParentTblID uint64,
	newParentTblID uint64,
) (bool, error) {
	changed := false
	for _, ct := range constraintDef.Cts {
		if def, ok1 := ct.(*engine.ForeignKeyDef); ok1 {
			for _, fkey := range def.Fkeys {
				if fkey == nil {
					return false, moerr.NewInternalError(ctx, "nil foreign key definition in ALTER COPY constraint")
				}
				if fkey.ForeignTbl != oldParentTblID {
					continue
				}
				for j, foreignColID := range fkey.ForeignCols {
					if newColDef, ok := changeColDefMap[foreignColID]; ok && foreignColID != newColDef.ColId {
						fkey.ForeignCols[j] = newColDef.ColId
						changed = true
					}
				}
				if fkey.ForeignTbl != newParentTblID {
					fkey.ForeignTbl = newParentTblID
					changed = true
				}
			}
		}
	}
	return changed, nil
}

func updateNewTableColId(c *Compile, copyRel engine.Relation, changeColDefMap map[uint64]*plan.ColDef) error {
	tableDefs, err := copyRel.TableDefs(c.proc.Ctx)
	if err != nil {
		return err
	}
	columnIDs := make(map[string]uint64, len(tableDefs))
	for _, def := range tableDefs {
		if attr, ok := def.(*engine.AttributeDef); ok {
			columnIDs[attr.Attr.Name] = attr.Attr.ID
		}
	}
	for _, colDef := range changeColDefMap {
		if id, ok := columnIDs[colDef.GetOriginCaseName()]; ok {
			colDef.ColId = id
		}
	}
	return nil
}

func reconcileAlterCopyParentForeignKeyReferences(
	c *Compile,
	fkeys []*plan.ForeignKeyDef,
	oldTableID uint64,
	newTableID uint64,
) error {
	for _, fkey := range fkeys {
		if fkey == nil {
			return moerr.NewInternalError(c.proc.Ctx, "nil foreign key definition in ALTER COPY")
		}
	}
	for _, parentTableID := range foreignKeyParentTableIDs(fkeys) {
		if err := updateParentTableRefChildTableIDForAlterCopy(
			c,
			parentTableID,
			oldTableID,
			newTableID,
		); err != nil {
			return err
		}
	}
	return nil
}

func updateParentTableRefChildTableIDForAlterCopy(
	c *Compile,
	parentTableID uint64,
	oldTableID uint64,
	newTableID uint64,
) error {
	_, _, fatherRelation, err := c.e.GetRelationById(c.proc.Ctx, c.proc.GetTxnOperator(), parentTableID)
	if err != nil {
		return err
	}
	oldCt, err := GetConstraintDef(c.proc.Ctx, fatherRelation)
	if err != nil {
		return err
	}
	reconcileRefChildTableID(oldCt, oldTableID, newTableID)
	return fatherRelation.UpdateConstraint(c.proc.Ctx, oldCt)
}

func uniqueNonZeroTableIDs(tableIDs []uint64) []uint64 {
	unique := make([]uint64, 0, len(tableIDs))
	seen := make(map[uint64]struct{}, len(tableIDs))
	for _, tableID := range tableIDs {
		if tableID == 0 {
			continue
		}
		if _, exists := seen[tableID]; exists {
			continue
		}
		seen[tableID] = struct{}{}
		unique = append(unique, tableID)
	}
	return unique
}

func foreignKeyParentTableIDs(fkeys []*plan.ForeignKeyDef) []uint64 {
	parentTableIDs := make([]uint64, 0, len(fkeys))
	for _, fkey := range fkeys {
		parentTableIDs = append(parentTableIDs, fkey.ForeignTbl)
	}
	return uniqueNonZeroTableIDs(parentTableIDs)
}

func cloneUnaffectedIndexes(
	c *Compile,
	dbName string,
	skipIndexesCopy map[string]bool,
	affectedCols []string,
	oriTblDef, newTblDef *plan.TableDef,
	cloneSnapshot *plan.Snapshot,
) (err error) {
	if len(skipIndexesCopy) == 0 {
		return nil
	}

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

		oriIdxColNameToTblName = make(map[string]*IndexTableInfo)
		newIdxColNameToTblName = make(map[string]*IndexTableInfo)
	)

	logutil.Infof("cloneUnaffectedIndex: affected cols %v\n", affectedCols)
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

		// The copy INSERT skipped these index tables. Plugin indexes also
		// consult their own rebuild policy below.
		if !skipIndexesCopy[idxTbl.IndexName] {
			// This index is affected index, skip it
			continue
		}

		if !idxTbl.TableExist || len(idxTbl.IndexTableName) == 0 {
			continue
		}

		affected := false
		if !idxTbl.Unique && indexplugin.IsPluginAlgo(idxTbl.IndexAlgo) {
			affected = isAlterAffectedPluginIndex(idxTbl, affectedCols)
		}

		if affected {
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
		//   - SkipWholeIndex: skip the entire index when async. Algorithms whose
		//     replacement hidden tables are repopulated after the copy rather than
		//     cloned (HNSW / CAGRA / IVF-PQ / fulltext) -- from the ts=0 CDC replay
		//     alone, or from the REINDEX their AlterCopyInitSQL seeds when their
		//     consumer cannot write the base (see alterCopyCdcSeed).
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
				// Escape identifiers here too: the db name may legally
				// contain a backtick (same class as issue #30550).
				sql := fmt.Sprintf("DELETE FROM %s WHERE TRUE", sqlquote.QualifiedIdent(dbName, newIdxTblName.IndexTableName))
				if err := c.runSqlWithOptions(
					sql,
					executor.StatementOption{}.WithDisableLock(),
				); err != nil {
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
			oriIdxObjRef, oriIdxTblDef, err = cctx.Resolve(dbName, oriIdxTblName.IndexTableName, cloneSnapshot, nil)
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

type alterCopyPartition struct {
	source, replica *plan.TableDef
}

// resolveAlterCopyPartitions retains the same source and replica members for
// clone eligibility and index population within this preparation attempt.
func (c *Compile) resolveAlterCopyPartitions(
	dbName string,
	replicaDB engine.Database,
	source, replica *plan.TableDef,
	snapshot *plan.Snapshot,
) ([]alterCopyPartition, bool, error) {
	ps := c.proc.GetPartitionService()
	if !ps.Enabled() || !features.IsPartitioned(source.GetFeatureFlag()) {
		return nil, true, nil
	}
	ctx := c.proc.Ctx
	txn := c.proc.GetTxnOperator()
	sourceTxn := txn
	sourceDB := replicaDB
	if snapshot != nil {
		sourceTxn = txn.CloneSnapshotOp(*snapshot.TS)
		var err error
		sourceDB, err = c.e.Database(ctx, dbName, sourceTxn)
		if err != nil {
			return nil, false, err
		}
	}
	old, err := ps.GetPartitionMetadata(ctx, source.GetTblId(), sourceTxn)
	if err != nil {
		return nil, false, err
	}
	newLayout, err := ps.GetPartitionMetadata(ctx, replica.GetTblId(), txn)
	if err != nil {
		return nil, false, err
	}
	if len(old.Partitions) == 0 || len(old.Partitions) != len(newLayout.Partitions) {
		return nil, false, moerr.NewInternalError(ctx, "ALTER COPY index partition domain changed")
	}
	targets := make(map[string]partition.Partition, len(newLayout.Partitions))
	for _, part := range newLayout.Partitions {
		targets[part.Name] = part
	}
	sameLayout := old.Method == newLayout.Method && old.Description == newLayout.Description &&
		slices.Equal(old.Columns, newLayout.Columns)
	pairs := make([]alterCopyPartition, 0, len(old.Partitions))
	for _, part := range old.Partitions {
		destination, ok := targets[part.Name]
		if !ok || part.Position != destination.Position {
			return nil, false, moerr.NewInternalError(ctx, "ALTER COPY index partition identity changed")
		}
		sameLayout = sameLayout && part.ExprStr == destination.ExprStr
		src, err := sourceDB.Relation(ctx, part.PartitionTableName, nil)
		if err != nil {
			return nil, false, err
		}
		dst, err := replicaDB.Relation(ctx, destination.PartitionTableName, nil)
		if err != nil {
			return nil, false, err
		}
		if src.GetTableID(ctx) != part.PartitionID || dst.GetTableID(ctx) != destination.PartitionID {
			return nil, false, moerr.NewTxnNeedRetryWithDefChanged(ctx)
		}
		pairs = append(pairs, alterCopyPartition{source: src.GetTableDef(ctx), replica: dst.GetTableDef(ctx)})
	}
	return pairs, sameLayout, nil
}

// resolveAlterTemporaryTable never falls through to a permanent table when a
// cached plan outlives its session alias. The relation ID is checked by callers.
func resolveAlterTemporaryTable(c *Compile, dbName string, def *plan.TableDef) (string, error) {
	if session := c.proc.GetSession(); session != nil {
		if name, ok := session.GetTempTable(dbName, def.Name); ok {
			return name, nil
		}
	}
	return "", moerr.NewNoSuchTable(c.proc.Ctx, dbName, def.Name)
}
