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
	"time"

	"github.com/google/uuid"
	"go.uber.org/zap"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/defines"
	"github.com/matrixorigin/matrixone/pkg/frontend/databranchutils"
	"github.com/matrixorigin/matrixone/pkg/logutil"
	"github.com/matrixorigin/matrixone/pkg/vm/engine"
)

// branchSnapshotName is a thin alias over the databranchutils helper so that
// the lion's share of the frontend package keeps reading naturally (the
// databranchutils helper is the single source of truth for the sname
// format).
func branchSnapshotName(childTableID uint64) string {
	return databranchutils.BranchSnapshotName(childTableID)
}

// branchSnapshotKind duplicates the shared constant for readability inside
// the frontend package. It must stay in lockstep with
// databranchutils.BranchSnapshotKind.
const branchSnapshotKind = databranchutils.BranchSnapshotKind

func branchMetadataReclaimSQL() string {
	return fmt.Sprintf(
		"select table_id, p_table_id, clone_ts, creator, level, table_deleted from %s.%s for update",
		catalog.MO_CATALOG, catalog.MO_BRANCH_METADATA,
	)
}

func historicalAlterLineageMetadataSQL() string {
	return branchMetadataReclaimSQL()
}

func historicalAlterLineageEdgeSQL() string {
	return fmt.Sprintf(
		"select sname, ts, account_name, database_name, table_name, obj_id from %s.%s where kind = '%s'",
		catalog.MO_CATALOG, catalog.MO_SNAPSHOTS, databranchutils.BranchSnapshotKind,
	)
}

func historicalSnapshotSourceSQL() string {
	return databranchutils.HistoricalSnapshotSourceSQL()
}

func historicalPitrSourceSQL() string {
	return fmt.Sprintf(
		"select level, account_name, database_name, table_name, obj_id, pitr_length, pitr_unit from %s.%s where pitr_status = 1",
		catalog.MO_CATALOG, catalog.MO_PITR,
	)
}

func historicalLineageQuery(
	ctx context.Context,
	bh BackgroundExec,
	sql string,
) ([]ExecResult, error) {
	bh.ClearExecResultSet()
	if err := bh.Exec(ctx, sql); err != nil {
		return nil, err
	}
	return getResultSet(ctx, bh)
}

func loadHistoricalAlterLineageDAG(
	ctx context.Context,
	bh BackgroundExec,
) (databranchutils.BranchReclaimDag, error) {
	erArray, err := historicalLineageQuery(ctx, bh, historicalAlterLineageMetadataSQL())
	if err != nil {
		return databranchutils.BranchReclaimDag{}, err
	}
	var rows []databranchutils.DataBranchMetadata
	for _, er := range erArray {
		for row := uint64(0); row < er.GetRowCount(); row++ {
			tableID, err := er.GetUint64(ctx, row, 0)
			if err != nil {
				return databranchutils.BranchReclaimDag{}, err
			}
			parentID, err := er.GetUint64(ctx, row, 1)
			if err != nil {
				return databranchutils.BranchReclaimDag{}, err
			}
			cloneTS, err := er.GetInt64(ctx, row, 2)
			if err != nil {
				return databranchutils.BranchReclaimDag{}, err
			}
			creator, err := er.GetUint64(ctx, row, 3)
			if err != nil {
				return databranchutils.BranchReclaimDag{}, err
			}
			level, err := er.GetString(ctx, row, 4)
			if err != nil {
				return databranchutils.BranchReclaimDag{}, err
			}
			deleted, err := er.GetInt64(ctx, row, 5)
			if err != nil {
				return databranchutils.BranchReclaimDag{}, err
			}
			rows = append(rows, databranchutils.DataBranchMetadata{
				TableID:      tableID,
				PTableID:     parentID,
				CloneTS:      cloneTS,
				Creator:      creator,
				Level:        level,
				TableDeleted: deleted != 0,
			})
		}
	}
	return databranchutils.NewBranchReclaimDag(rows), nil
}

func loadHistoricalAlterLineageEdges(
	ctx context.Context,
	bh BackgroundExec,
) (map[uint64]databranchutils.HistoricalLineageEdge, error) {
	erArray, err := historicalLineageQuery(ctx, bh, historicalAlterLineageEdgeSQL())
	if err != nil {
		return nil, err
	}
	edges := make(map[uint64]databranchutils.HistoricalLineageEdge)
	for _, er := range erArray {
		for row := uint64(0); row < er.GetRowCount(); row++ {
			sname, err := er.GetString(ctx, row, 0)
			if err != nil {
				return nil, err
			}
			childID, ok := databranchutils.ParseBranchSnapshotName(sname)
			if !ok {
				continue
			}
			cloneTS, err := er.GetInt64(ctx, row, 1)
			if err != nil {
				return nil, err
			}
			accountName, err := er.GetString(ctx, row, 2)
			if err != nil {
				return nil, err
			}
			databaseName, err := er.GetString(ctx, row, 3)
			if err != nil {
				return nil, err
			}
			tableName, err := er.GetString(ctx, row, 4)
			if err != nil {
				return nil, err
			}
			parentID, err := er.GetUint64(ctx, row, 5)
			if err != nil {
				return nil, err
			}
			edges[childID] = databranchutils.HistoricalLineageEdge{
				ChildTableID:  childID,
				ParentTableID: parentID,
				CloneTS:       cloneTS,
				AccountName:   accountName,
				DatabaseName:  databaseName,
				TableName:     tableName,
			}
		}
	}
	return edges, nil
}

func loadHistoricalSnapshots(
	ctx context.Context,
	bh BackgroundExec,
) ([]databranchutils.HistoricalSource, error) {
	snapshotRows, err := historicalLineageQuery(ctx, bh, historicalSnapshotSourceSQL())
	if err != nil {
		return nil, err
	}
	var sources []databranchutils.HistoricalSource
	for _, er := range snapshotRows {
		for row := uint64(0); row < er.GetRowCount(); row++ {
			oldestTS, err := er.GetInt64(ctx, row, 0)
			if err != nil {
				return nil, err
			}
			source, err := historicalSourceFromResult(ctx, er, row, 1, oldestTS)
			if err != nil {
				return nil, err
			}
			source.UserSnapshot = true
			sources = append(sources, source)
		}
	}
	return sources, nil
}

func loadHistoricalSources(
	ctx context.Context,
	bh BackgroundExec,
	now time.Time,
) ([]databranchutils.HistoricalSource, error) {
	sources, err := loadHistoricalSnapshots(ctx, bh)
	if err != nil {
		return nil, err
	}
	pitrRows, err := historicalLineageQuery(ctx, bh, historicalPitrSourceSQL())
	if err != nil {
		return nil, err
	}
	for _, er := range pitrRows {
		for row := uint64(0); row < er.GetRowCount(); row++ {
			length, err := er.GetInt64(ctx, row, 5)
			if err != nil {
				return nil, err
			}
			unit, err := er.GetString(ctx, row, 6)
			if err != nil {
				return nil, err
			}
			oldestTS, err := databranchutils.PitrRetentionLowerBound(now, int(length), unit)
			if err != nil {
				return nil, err
			}
			source, err := historicalSourceFromResult(ctx, er, row, 0, oldestTS)
			if err != nil {
				return nil, err
			}
			sources = append(sources, source)
		}
	}
	return sources, nil
}

func loadLineageTenantSnapshots(ctx context.Context, bh BackgroundExec, accounts []string, branchOwners []uint32) ([]databranchutils.HistoricalSource, error) {
	results, err := historicalLineageQuery(ctx, bh, databranchutils.LineageSnapshotAccountsSQL(accounts, branchOwners...))
	if err != nil {
		return nil, err
	}
	var ids []uint32
	for _, er := range results {
		for row := uint64(0); row < er.GetRowCount(); row++ {
			accountID, err := er.GetInt64(ctx, row, 0)
			if err != nil {
				return nil, err
			}
			ids = append(ids, uint32(accountID))
		}
	}
	var sources []databranchutils.HistoricalSource
	for _, id := range ids {
		snapshots, err := loadHistoricalSnapshots(defines.AttachAccountId(ctx, id), bh)
		if err != nil {
			return nil, err
		}
		sources = append(sources, snapshots...)
	}
	return sources, nil
}

func loadHistoricalSnapshotTableIDs(
	ctx context.Context, bh BackgroundExec, sources []databranchutils.HistoricalSource, tableIDs []uint64,
) ([]uint64, error) {
	var tables []uint64
	for _, query := range databranchutils.HistoricalSnapshotTableQueries(sources, tableIDs, 0) {
		results, err := historicalLineageQuery(ctx, bh, query)
		if err != nil {
			return nil, err
		}
		for _, result := range results {
			for row := uint64(0); row < result.GetRowCount(); row++ {
				id, err := result.GetUint64(ctx, row, 0)
				if err != nil {
					return nil, err
				}
				tables = append(tables, id)
			}
		}
	}
	return tables, nil
}

func historicalSourceFromResult(
	ctx context.Context,
	er ExecResult,
	row, start uint64,
	oldestTS int64,
) (databranchutils.HistoricalSource, error) {
	level, err := er.GetString(ctx, row, start)
	if err != nil {
		return databranchutils.HistoricalSource{}, err
	}
	accountName, err := er.GetString(ctx, row, start+1)
	if err != nil {
		return databranchutils.HistoricalSource{}, err
	}
	databaseName, err := er.GetString(ctx, row, start+2)
	if err != nil {
		return databranchutils.HistoricalSource{}, err
	}
	tableName, err := er.GetString(ctx, row, start+3)
	if err != nil {
		return databranchutils.HistoricalSource{}, err
	}
	objectID, err := er.GetUint64(ctx, row, start+4)
	if err != nil {
		return databranchutils.HistoricalSource{}, err
	}
	return databranchutils.HistoricalSource{
		Level:        level,
		AccountName:  accountName,
		DatabaseName: databaseName,
		TableName:    tableName,
		ObjectID:     objectID,
		OldestTS:     oldestTS,
	}, nil
}

func compactHistoricalAlterLineageWithBH(
	ctx context.Context,
	bh BackgroundExec,
	now time.Time,
) error {
	sysCtx := defines.AttachAccountId(ctx, sysAccountID)
	dag, err := loadHistoricalAlterLineageDAG(sysCtx, bh)
	if err != nil {
		return err
	}
	edges, err := loadHistoricalAlterLineageEdges(sysCtx, bh)
	if err != nil {
		return err
	}
	sources, err := loadHistoricalSources(sysCtx, bh, now)
	if err != nil {
		return err
	}
	plan, err := databranchutils.CompleteAlterLineageCompactionPlan(dag, edges, sources,
		func(accounts []string, branchOwners []uint32) ([]databranchutils.HistoricalSource, error) {
			return loadLineageTenantSnapshots(sysCtx, bh, accounts, branchOwners)
		},
		func(sources []databranchutils.HistoricalSource, tableIDs []uint64) ([]uint64, error) {
			return loadHistoricalSnapshotTableIDs(sysCtx, bh, sources, tableIDs)
		},
	)
	if err != nil || len(plan.TableIDs) == 0 {
		return err
	}
	for _, sql := range []string{
		databranchutils.BuildAlterLineageSnapshotDeleteSQL(plan.SnapshotNames),
		databranchutils.BuildAlterLineageMetadataDeleteSQL(plan.TableIDs),
	} {
		bh.ClearExecResultSet()
		if err = bh.Exec(sysCtx, sql); err != nil {
			return err
		}
	}
	return nil
}

type pickRestoreSide struct {
	owner branchIdentity
	rel   engine.Relation
	path  []uint64
	times []types.TS
}

func pickRestoreLineageRoot(
	ctx context.Context, ses *Session, bh BackgroundExec, dag *databranchutils.DataBranchDAG,
	side pickRestoreSide, snapshot types.TS,
) (engine.Relation, branchIdentity, types.TS, error) {
	for i := 1; i < len(side.path); i++ {
		if dag.IsLineageOnly(side.path[i]) {
			continue
		}
		// At the first logical fork, the parent belongs to the root
		// lineage, even if it had already been physically rebuilt.
		return openPickForkRoot(ctx, ses, bh, side.path[i-1], side.path[i], snapshot, side.times[i])
	}
	return side.rel, side.owner, snapshot, nil
}

// openPickForkRoot resolves the root-side generation by physical ID. The
// global catalog can identify the owner even for a fork through a publisher.
func openPickForkRoot(
	ctx context.Context, ses *Session, bh BackgroundExec, tableID, childID uint64, snapshot, forkSnapshot types.TS,
) (engine.Relation, branchIdentity, types.TS, error) {
	sysCtx := defines.AttachAccountId(ctx, catalog.System_Account)
	defer bh.ClearExecResultSet()
	openAt := func(at types.TS) (engine.Relation, branchIdentity, error) {
		query := fmt.Sprintf("select account_id from mo_catalog.mo_tables {MO_TS = '%s'} where rel_id = %d", at.ToString(), tableID)
		results, err := historicalLineageQuery(sysCtx, bh, query)
		if err != nil {
			return nil, branchIdentity{}, err
		}
		for _, result := range results {
			if result.GetRowCount() == 0 {
				continue
			}
			account, err := result.GetUint64(sysCtx, 0, 0)
			if err != nil {
				return nil, branchIdentity{}, err
			}
			owner := localOperandIdentity(ctx, uint32(account))
			return reopenDataBranchNodeByID(ctx, ses, bh, []branchIdentity{owner}, tableID, at)
		}
		return nil, branchIdentity{}, nil
	}
	var rel engine.Relation
	var owner branchIdentity
	at, err := lookupPickForkParent(sysCtx, ses, childID, snapshot, forkSnapshot, func(at types.TS) (bool, error) {
		var err error
		rel, owner, err = openAt(at)
		return rel != nil, err
	})
	return rel, owner, at, err
}

// lookupPickForkParent tries the catalog views in which a logical fork's
// parent can still be visible. A parent created in the same transaction as
// its child first appears at the child's catalog commit.
func lookupPickForkParent(ctx context.Context, ses FeSession, childID uint64, snapshot, forkSnapshot types.TS,
	lookup func(types.TS) (bool, error),
) (types.TS, error) {
	for _, at := range []types.TS{snapshot, forkSnapshot} {
		if at.IsEmpty() {
			continue
		}
		if ok, err := lookup(at); ok || err != nil {
			return at, err
		}
	}
	if ses != nil && !forkSnapshot.IsEmpty() && forkSnapshot.LT(&snapshot) {
		created, err := getTableCreationCommitTSByCollectChanges(
			ctx, ses, catalog.System_Account, nil, childID, snapshot, forkSnapshot.Next(), false, true,
		)
		if err != nil {
			// Collected catalog history can expire. Let protected PICK
			// fail closed if the original root cannot be established.
			if moerr.IsMoErrCode(err, moerr.ErrNoSuchTable) || moerr.IsMoErrCode(err, moerr.ErrStaleRead) {
				return types.TS{}, nil
			}
			return types.TS{}, err
		}
		if !created.IsEmpty() {
			_, err = lookup(created)
			return created, err
		}
	}
	return types.TS{}, nil
}

// loadBranchDAGWithBH reads mo_branch_metadata under the sys account and
// returns an in-memory DAG. It is used by the frontend reclaim entry point
// which has a BackgroundExec available.
func loadBranchDAGWithBH(
	ctx context.Context,
	bh BackgroundExec,
) (databranchutils.BranchReclaimDag, error) {
	sysCtx := defines.AttachAccountId(ctx, sysAccountID)
	bh.ClearExecResultSet()
	// `FOR UPDATE` serialises sibling reclaim paths (design §5.3). Without
	// it, two concurrent drops in the same DAG `A → {B, C}` would each
	// read `mo_branch_metadata` from their own txn snapshot, each miss
	// their sibling's `table_deleted=true` flip, and each decline to
	// reclaim `__mo_branch_<A>` — leaking the snapshot forever (review
	// PR#24313 blocking issue #1).
	sql := branchMetadataReclaimSQL()
	if err := bh.Exec(sysCtx, sql); err != nil {
		return databranchutils.BranchReclaimDag{}, err
	}

	erArray, err := getResultSet(sysCtx, bh)
	if err != nil {
		return databranchutils.BranchReclaimDag{}, err
	}

	if !execResultArrayHasData(erArray) {
		return databranchutils.NewBranchReclaimDag(nil), nil
	}

	var rows []databranchutils.DataBranchMetadata
	for _, er := range erArray {
		rowCount := er.GetRowCount()
		for row := uint64(0); row < rowCount; row++ {
			tableID, gerr := er.GetUint64(sysCtx, row, 0)
			if gerr != nil {
				return databranchutils.BranchReclaimDag{}, gerr
			}
			parentID, gerr := er.GetUint64(sysCtx, row, 1)
			if gerr != nil {
				return databranchutils.BranchReclaimDag{}, gerr
			}
			cloneTS, gerr := er.GetInt64(sysCtx, row, 2)
			if gerr != nil {
				return databranchutils.BranchReclaimDag{}, gerr
			}
			creator, gerr := er.GetUint64(sysCtx, row, 3)
			if gerr != nil {
				return databranchutils.BranchReclaimDag{}, gerr
			}
			level, gerr := er.GetString(sysCtx, row, 4)
			if gerr != nil {
				return databranchutils.BranchReclaimDag{}, gerr
			}
			deletedInt, gerr := er.GetInt64(sysCtx, row, 5)
			if gerr != nil {
				return databranchutils.BranchReclaimDag{}, gerr
			}
			rows = append(rows, databranchutils.DataBranchMetadata{
				TableID:      tableID,
				CloneTS:      cloneTS,
				PTableID:     parentID,
				Creator:      creator,
				Level:        level,
				TableDeleted: deletedInt != 0,
			})
		}
	}
	return databranchutils.NewBranchReclaimDag(rows), nil
}

// reclaimAccountOwnedBranchMetadataWithBH reclaims only normal branch edges
// whose complete descendant subtree is deleted. The account owner is used to
// choose roots, while ancestor edges are included in the returned plan so a
// child-account drop can finish reclaiming a chain retained by an earlier
// source-account drop.
func reclaimAccountOwnedBranchMetadataWithBH(
	ctx context.Context,
	bh BackgroundExec,
	accountID uint64,
) error {
	dag, err := loadBranchDAGWithBH(ctx, bh)
	if err != nil {
		return err
	}
	plan := databranchutils.ComputeAccountBranchReclaimPlan(dag, accountID)
	sysCtx := defines.AttachAccountId(ctx, sysAccountID)
	for _, sql := range []string{
		databranchutils.BuildBranchSnapshotDeleteSQL(plan.SnapshotNames),
		databranchutils.BuildBranchMetadataDeleteSQL(plan.MetadataTableIDs),
	} {
		if sql == "" {
			continue
		}
		bh.ClearExecResultSet()
		if err = bh.Exec(sysCtx, sql); err != nil {
			return err
		}
	}
	return nil
}

// getBranchParentAccountName resolves the account name for the source
// account id recorded on the receipt. It is cached on the receipt to avoid
// repeated lookups when the same receipt is used for both metadata and
// snapshot inserts.
func getBranchParentAccountName(
	ctx context.Context,
	bh BackgroundExec,
	receipt *cloneReceipt,
) (string, error) {
	if receipt.srcAccountName != "" {
		return receipt.srcAccountName, nil
	}
	if receipt.srcAccount == sysAccountID {
		receipt.srcAccountName = sysAccountName
		return receipt.srcAccountName, nil
	}
	sysCtx := defines.AttachAccountId(ctx, sysAccountID)
	bh.ClearExecResultSet()
	sql := fmt.Sprintf(
		"select account_name from %s.mo_account where account_id = %d",
		catalog.MO_CATALOG, receipt.srcAccount,
	)
	if err := bh.Exec(sysCtx, sql); err != nil {
		return "", err
	}
	erArray, err := getResultSet(sysCtx, bh)
	if err != nil {
		return "", err
	}
	if !execResultArrayHasData(erArray) {
		return "", moerr.NewInternalErrorf(ctx,
			"branch protect snapshot: cannot resolve account name for id %d",
			receipt.srcAccount)
	}
	name, err := erArray[0].GetString(sysCtx, 0, 0)
	if err != nil {
		return "", err
	}
	receipt.srcAccountName = name
	return name, nil
}

// createBranchProtectSnapshot inserts `kind='branch'` rows into mo_snapshots
// that pin each parent table at the edge's clone_ts. It must run inside the
// same background-executor txn that produced the matching
// mo_branch_metadata row so both inserts commit or roll back together
// (§5.2).
//
// It is a no-op for clone receipts whose ids were never populated (e.g.
// restore-time clones that bypassed the branch-metadata hook). This mirrors
// updateBranchMetaTable's short-circuit behaviour.
func createBranchProtectSnapshot(
	ctx context.Context, ses *Session, bh BackgroundExec, receipts ...*cloneReceipt,
) error {
	valid := make([]*cloneReceipt, 0, len(receipts))
	for _, receipt := range receipts {
		if receipt != nil && receipt.dstTableID != 0 && receipt.srcTableID != 0 {
			valid = append(valid, receipt)
		}
	}
	if len(valid) == 0 {
		return nil
	}
	// Account identity is fixed by the clone admission. Resolve it once for all
	// table receipts from that source account, rather than once per table.
	accounts := make(map[uint32]string)
	prefix := fmt.Sprintf(
		`insert into %s.%s(snapshot_id, sname, ts, level, account_name, database_name, table_name, obj_id, kind) values`,
		catalog.MO_CATALOG, catalog.MO_SNAPSHOTS,
	)
	if err := execBranchCloneCatalogBatches(ctx, bh, prefix, valid, func(receipt *cloneReceipt) (string, error) {
		if receipt.srcAccountName == "" {
			receipt.srcAccountName = accounts[receipt.srcAccount]
		}
		parentAccountName, err := getBranchParentAccountName(ctx, bh, receipt)
		if err != nil {
			return "", err
		}
		accounts[receipt.srcAccount] = parentAccountName
		newUUID, err := uuid.NewV7()
		if err != nil {
			return "", err
		}
		// Keep every child's own protection identity and timestamp; only the SQL
		// execution is batched. Quote identifiers used as values like the table path.
		return fmt.Sprintf("(%s, %s, %d, %s, %s, %s, %s, %d, %s)",
			quoteSQLStringLiteral(newUUID.String()), quoteSQLStringLiteral(branchSnapshotName(receipt.dstTableID)),
			receipt.snapshotTS, quoteSQLStringLiteral(dataBranchLevel_Table), quoteSQLStringLiteral(parentAccountName),
			quoteSQLStringLiteral(receipt.srcDb), quoteSQLStringLiteral(receipt.srcTbl), receipt.srcTableID,
			quoteSQLStringLiteral(branchSnapshotKind)), nil
	}); err != nil {
		return err
	}
	for _, receipt := range valid {
		logutil.Info("DataBranch-ProtectSnapshot-Create", zap.Uint64("child_tid", receipt.dstTableID),
			zap.Uint64("parent_tid", receipt.srcTableID), zap.String("parent_account", receipt.srcAccountName),
			zap.Int64("clone_ts", receipt.snapshotTS))
	}
	_ = ses
	return nil
}
