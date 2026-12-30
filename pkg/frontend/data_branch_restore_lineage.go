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

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/defines"
	"github.com/matrixorigin/matrixone/pkg/frontend/databranchutils"
)

type restoredBranchLineage struct {
	parentTableID uint64
	cloneTS       int64
	creator       uint64
	level         string
}

type preparedRestitch struct {
	lineage    *restoredBranchLineage
	protection *snapshotRecord
	ancestors  []restoredBranchAncestor
}

func restoredBranchLineageMetadataSQL(receipt *cloneReceipt) string {
	return fmt.Sprintf(
		"select p_table_id, clone_ts, creator, level from %s.%s {MO_TS = %d} where table_id = %d and table_deleted = false",
		catalog.MO_CATALOG,
		catalog.MO_BRANCH_METADATA,
		receipt.snapshotTS,
		receipt.srcTableID,
	)
}

func restoredBranchAncestorLineageMetadataSQL(receipt *cloneReceipt, tableID uint64) string {
	return fmt.Sprintf(
		"select p_table_id, clone_ts, creator, level from %s.%s {MO_TS = %d} where table_id = %d",
		catalog.MO_CATALOG,
		catalog.MO_BRANCH_METADATA,
		receipt.snapshotTS,
		tableID,
	)
}

func restoredBranchProtectionSQLForTable(snapshotTS int64, tableID uint64, historical bool) string {
	timestamp := ""
	if historical {
		timestamp = fmt.Sprintf(" {MO_TS = %d}", snapshotTS)
	}
	return fmt.Sprintf(
		"select snapshot_id, sname, ts, level, account_name, database_name, table_name, obj_id, kind from %s.%s%s where sname = %s and kind = %s",
		catalog.MO_CATALOG,
		catalog.MO_SNAPSHOTS,
		timestamp,
		quoteSQLStringLiteral(branchSnapshotName(tableID)),
		quoteSQLStringLiteral(branchSnapshotKind),
	)
}

func restoredBranchProtectionSQL(receipt *cloneReceipt) string {
	return restoredBranchProtectionSQLForTable(receipt.snapshotTS, receipt.srcTableID, true)
}

func restoredBranchAncestorProtectionSQL(receipt *cloneReceipt, tableID uint64) string {
	return restoredBranchProtectionSQLForTable(receipt.snapshotTS, tableID, true)
}

func currentRestoredBranchProtectionSQL(tableID uint64) string {
	return restoredBranchProtectionSQLForTable(0, tableID, false)
}

func loadRestoredBranchLineageRow(
	ctx context.Context,
	bh BackgroundExec,
	sql string,
	tableID uint64,
	duplicateRows string,
) (*restoredBranchLineage, error) {
	results, err := historicalLineageQuery(ctx, bh, sql)
	if err != nil {
		return nil, err
	}

	var lineage *restoredBranchLineage
	for _, result := range results {
		for row := uint64(0); row < result.GetRowCount(); row++ {
			if lineage != nil {
				return nil, moerr.NewInternalErrorf(ctx,
					"restore branch lineage: multiple %s for table %d", duplicateRows, tableID)
			}
			lineage = &restoredBranchLineage{}
			if lineage.parentTableID, err = result.GetUint64(ctx, row, 0); err != nil {
				return nil, err
			}
			if lineage.cloneTS, err = result.GetInt64(ctx, row, 1); err != nil {
				return nil, err
			}
			if lineage.creator, err = result.GetUint64(ctx, row, 2); err != nil {
				return nil, err
			}
			if lineage.level, err = result.GetString(ctx, row, 3); err != nil {
				return nil, err
			}
		}
	}
	return lineage, nil
}

func loadRestoredBranchLineage(
	ctx context.Context,
	bh BackgroundExec,
	receipt *cloneReceipt,
) (*restoredBranchLineage, error) {
	return loadRestoredBranchLineageRow(
		ctx, bh, restoredBranchLineageMetadataSQL(receipt), receipt.srcTableID, "active rows",
	)
}

func loadRestoredBranchProtectionRow(
	ctx context.Context,
	bh BackgroundExec,
	sql string,
	tableID uint64,
) (*snapshotRecord, error) {
	results, err := historicalLineageQuery(ctx, bh, sql)
	if err != nil {
		return nil, err
	}

	var protection *snapshotRecord
	for _, result := range results {
		for row := uint64(0); row < result.GetRowCount(); row++ {
			if protection != nil {
				return nil, moerr.NewInternalErrorf(ctx,
					"restore branch lineage: multiple protection rows for table %d", tableID)
			}
			protection = &snapshotRecord{}
			if protection.snapshotId, err = result.GetString(ctx, row, 0); err != nil {
				return nil, err
			}
			if protection.snapshotName, err = result.GetString(ctx, row, 1); err != nil {
				return nil, err
			}
			if protection.ts, err = result.GetInt64(ctx, row, 2); err != nil {
				return nil, err
			}
			if protection.level, err = result.GetString(ctx, row, 3); err != nil {
				return nil, err
			}
			if protection.accountName, err = result.GetString(ctx, row, 4); err != nil {
				return nil, err
			}
			if protection.databaseName, err = result.GetString(ctx, row, 5); err != nil {
				return nil, err
			}
			if protection.tableName, err = result.GetString(ctx, row, 6); err != nil {
				return nil, err
			}
			if protection.objId, err = result.GetUint64(ctx, row, 7); err != nil {
				return nil, err
			}
			if protection.kind, err = result.GetString(ctx, row, 8); err != nil {
				return nil, err
			}
		}
	}
	return protection, nil
}

func loadRestoredBranchProtection(
	ctx context.Context,
	bh BackgroundExec,
	receipt *cloneReceipt,
) (*snapshotRecord, error) {
	return loadRestoredBranchProtectionRow(
		ctx, bh, restoredBranchProtectionSQL(receipt), receipt.srcTableID,
	)
}

type restoredBranchProtectionInsert struct {
	childTableID uint64
	record       *snapshotRecord
}

type restoredBranchAncestor struct {
	tableID    uint64
	lineage    *restoredBranchLineage
	protection *snapshotRecord
}

func restoredBranchProtectionMatchesLineage(
	protection *snapshotRecord,
	lineage *restoredBranchLineage,
) bool {
	return protection.objId == lineage.parentTableID && protection.ts == lineage.cloneTS
}

func collectRestoredBranchHistory(
	ctx context.Context,
	bh BackgroundExec,
	receipt *cloneReceipt,
	lineage *restoredBranchLineage,
) (*snapshotRecord, []restoredBranchAncestor, error) {
	directProtection, err := loadRestoredBranchProtection(ctx, bh, receipt)
	if err != nil {
		return nil, nil, err
	}
	// Legacy snapshots can predate branch protection records. Preserve
	// their existing lineage without inventing a retention timestamp.
	if directProtection != nil && !restoredBranchProtectionMatchesLineage(directProtection, lineage) {
		return nil, nil, moerr.NewInternalErrorf(ctx,
			"restore branch lineage: protection for table %d does not match its lineage",
			receipt.srcTableID)
	}

	// A restored descendant makes every ancestor edge reachable again.
	// Ancestors may already be deleted at the restore timestamp, so their
	// historical lineage lookup deliberately includes deleted rows.
	var ancestors []restoredBranchAncestor
	visited := make(map[uint64]struct{})
	visited[receipt.srcTableID] = struct{}{}
	for ancestorID := lineage.parentTableID; ancestorID != 0; {
		if _, seen := visited[ancestorID]; seen {
			return nil, nil, moerr.NewInternalErrorf(ctx,
				"restore branch lineage: ancestor cycle at table %d", ancestorID)
		}
		visited[ancestorID] = struct{}{}

		ancestor, err := loadRestoredBranchLineageRow(
			ctx, bh, restoredBranchAncestorLineageMetadataSQL(receipt, ancestorID),
			ancestorID, "historical rows",
		)
		if err != nil {
			return nil, nil, err
		}
		protection, err := loadRestoredBranchProtectionRow(
			ctx, bh, restoredBranchAncestorProtectionSQL(receipt, ancestorID), ancestorID,
		)
		if err != nil {
			return nil, nil, err
		}
		if ancestor == nil {
			if protection != nil {
				return nil, nil, moerr.NewInternalErrorf(ctx,
					"restore branch lineage: protection for table %d has no historical lineage",
					ancestorID)
			}
			break
		}
		if protection != nil && !restoredBranchProtectionMatchesLineage(protection, ancestor) {
			return nil, nil, moerr.NewInternalErrorf(ctx,
				"restore branch lineage: protection for table %d does not match its lineage",
				ancestorID)
		}
		ancestors = append(ancestors, restoredBranchAncestor{
			tableID:    ancestorID,
			lineage:    ancestor,
			protection: protection,
		})
		ancestorID = ancestor.parentTableID
	}
	return directProtection, ancestors, nil
}

func loadCurrentRestoredBranchLineage(
	ctx context.Context,
	bh BackgroundExec,
) (map[uint64][]databranchutils.DataBranchMetadata, error) {
	results, err := historicalLineageQuery(ctx, bh, historicalAlterLineageMetadataSQL())
	if err != nil {
		return nil, err
	}
	rows := make(map[uint64][]databranchutils.DataBranchMetadata)
	for _, result := range results {
		for row := uint64(0); row < result.GetRowCount(); row++ {
			var metadata databranchutils.DataBranchMetadata
			if metadata.TableID, err = result.GetUint64(ctx, row, 0); err != nil {
				return nil, err
			}
			if metadata.PTableID, err = result.GetUint64(ctx, row, 1); err != nil {
				return nil, err
			}
			if metadata.CloneTS, err = result.GetInt64(ctx, row, 2); err != nil {
				return nil, err
			}
			if metadata.Creator, err = result.GetUint64(ctx, row, 3); err != nil {
				return nil, err
			}
			if metadata.Level, err = result.GetString(ctx, row, 4); err != nil {
				return nil, err
			}
			deleted, err := result.GetInt64(ctx, row, 5)
			if err != nil {
				return nil, err
			}
			metadata.TableDeleted = deleted != 0
			rows[metadata.TableID] = append(rows[metadata.TableID], metadata)
		}
	}
	return rows, nil
}

func refreshRestoredBranchLineageSnapshot(ctx context.Context, bh BackgroundExec) error {
	back, ok := bh.(*backExec)
	if !ok {
		return nil
	}
	txnOp := back.getTxn()
	if txnOp == nil || txnOp.GetWorkspace() == nil {
		return moerr.NewInternalError(ctx, "restore branch lineage: missing transaction workspace")
	}
	if !txnOp.Txn().IsPessimistic() || !txnOp.Txn().IsRCIsolation() {
		return moerr.NewInternalError(ctx,
			"restore branch lineage requires a pessimistic read committed transaction")
	}
	// Use the same TN-ordered frontier as lifecycle admission. A local clock
	// reading alone cannot order this refresh after a prior lock holder.
	ses := back.backSes.upstream
	if ses == nil {
		return moerr.NewInternalError(ctx, "restore branch lineage: missing upstream session")
	}
	return advanceFeatureLimitTxnSnapshot(ctx, ses, txnOp)
}

func lockRestoredBranchLineageDAG(
	ctx context.Context,
	bh BackgroundExec,
) (map[uint64][]databranchutils.DataBranchMetadata, error) {
	// This is the same full-metadata lock used by branch reclamation and ALTER
	// compaction. Hold it in the surrounding restore transaction through commit.
	if _, err := historicalLineageQuery(ctx, bh, historicalAlterLineageMetadataSQL()); err != nil {
		return nil, err
	}
	// A locking read can wait without advancing its transaction snapshot. After
	// acquiring the DAG lock, cross the applied log tail and re-read both metadata
	// and protection so a completed sibling reclaim cannot be missed.
	if err := refreshRestoredBranchLineageSnapshot(ctx, bh); err != nil {
		return nil, err
	}
	return loadCurrentRestoredBranchLineage(ctx, bh)
}

func restoredBranchCurrentLineageMatches(
	current databranchutils.DataBranchMetadata,
	historical *restoredBranchLineage,
) bool {
	return current.PTableID == historical.parentTableID &&
		current.CloneTS == historical.cloneTS &&
		current.Creator == historical.creator &&
		current.Level == historical.level
}

func reconcileRestoredBranchLineage(
	ctx context.Context,
	bh BackgroundExec,
	receipt *cloneReceipt,
	lineage *restoredBranchLineage,
	directProtection *snapshotRecord,
	ancestors []restoredBranchAncestor,
	current map[uint64][]databranchutils.DataBranchMetadata,
) ([]databranchutils.DataBranchMetadata, []restoredBranchProtectionInsert, error) {
	if len(current[receipt.dstTableID]) != 0 {
		return nil, nil, moerr.NewInternalErrorf(ctx,
			"restore branch lineage: current lineage already exists for restored table %d",
			receipt.dstTableID)
	}

	metadataInserts := make([]databranchutils.DataBranchMetadata, 0, len(ancestors))
	for _, ancestor := range ancestors {
		rows := current[ancestor.tableID]
		if len(rows) > 1 {
			return nil, nil, moerr.NewInternalErrorf(ctx,
				"restore branch lineage: multiple current rows for table %d", ancestor.tableID)
		}
		if len(rows) == 1 {
			if !restoredBranchCurrentLineageMatches(rows[0], ancestor.lineage) {
				return nil, nil, moerr.NewInternalErrorf(ctx,
					"restore branch lineage: current lineage for table %d does not match its historical lineage",
					ancestor.tableID)
			}
			// In particular, never resurrect a deleted ancestor or change its level.
			continue
		}
		if !databranchutils.IsRebuildLineageLevel(ancestor.lineage.level) {
			return nil, nil, moerr.NewInternalErrorf(ctx,
				"restore branch lineage: current lineage for ordinary ancestor %d is missing",
				ancestor.tableID)
		}
		// ALTER compaction can remove an unowned physical generation. Recreate
		// only that historical edge, as deleted history; the restored direct table
		// is the sole row made live by this repair.
		metadataInserts = append(metadataInserts, databranchutils.DataBranchMetadata{
			TableID:      ancestor.tableID,
			PTableID:     ancestor.lineage.parentTableID,
			CloneTS:      ancestor.lineage.cloneTS,
			Creator:      ancestor.lineage.creator,
			Level:        ancestor.lineage.level,
			TableDeleted: true,
		})
	}

	protectionInserts := make([]restoredBranchProtectionInsert, 0, len(ancestors)+1)
	if directProtection != nil {
		currentProtection, err := loadRestoredBranchProtectionRow(
			ctx, bh, currentRestoredBranchProtectionSQL(receipt.dstTableID), receipt.dstTableID,
		)
		if err != nil {
			return nil, nil, err
		}
		if currentProtection != nil {
			if !restoredBranchProtectionMatchesLineage(currentProtection, lineage) {
				return nil, nil, moerr.NewInternalErrorf(ctx,
					"restore branch lineage: current protection for table %d does not match its historical lineage",
					receipt.dstTableID)
			}
		} else {
			protectionInserts = append(protectionInserts, restoredBranchProtectionInsert{
				childTableID: receipt.dstTableID,
				record:       directProtection,
			})
		}
	}

	for _, ancestor := range ancestors {
		// ALTER compaction retains ownership of ALTER protection. Restore walks
		// those generations but republishes only ordinary branch protections.
		if ancestor.protection == nil || databranchutils.IsRebuildLineageLevel(ancestor.lineage.level) {
			continue
		}
		currentProtection, err := loadRestoredBranchProtectionRow(
			ctx, bh, currentRestoredBranchProtectionSQL(ancestor.tableID), ancestor.tableID,
		)
		if err != nil {
			return nil, nil, err
		}
		if currentProtection != nil {
			if !restoredBranchProtectionMatchesLineage(currentProtection, ancestor.lineage) {
				return nil, nil, moerr.NewInternalErrorf(ctx,
					"restore branch lineage: current protection for table %d does not match its historical lineage",
					ancestor.tableID)
			}
			continue
		}
		protectionInserts = append(protectionInserts, restoredBranchProtectionInsert{
			childTableID: ancestor.tableID,
			record:       ancestor.protection,
		})
	}
	return metadataInserts, protectionInserts, nil
}

func restoredBranchLineageInsertSQL(
	tableID uint64,
	lineage *restoredBranchLineage,
	deleted bool,
) string {
	return fmt.Sprintf(
		"insert into %s.%s values(%d, %d, %d, %d, %s, %t)",
		catalog.MO_CATALOG,
		catalog.MO_BRANCH_METADATA,
		tableID,
		lineage.cloneTS,
		lineage.parentTableID,
		lineage.creator,
		quoteSQLStringLiteral(lineage.level),
		deleted,
	)
}

// Read the same historical cut used by the clone. The restored table's
// physical identity is assigned by the clone in the current transaction.
func prepareRestoredBranchLineage(
	sysCtx context.Context, bh BackgroundExec, receipt *cloneReceipt,
) (preparedRestitch, error) {
	lineage, err := loadRestoredBranchLineage(sysCtx, bh, receipt)
	if err != nil {
		return preparedRestitch{}, err
	}
	// Plain physical rebuild edges are physical history. A rebuilt branch also
	// carries logical branching and must keep its ancestor protections.
	if lineage == nil || !databranchutils.IsLiveBranchLevel(lineage.level) {
		return preparedRestitch{}, nil
	}
	protection, ancestors, err := collectRestoredBranchHistory(sysCtx, bh, receipt, lineage)
	if err != nil {
		return preparedRestitch{}, err
	}
	return preparedRestitch{lineage, protection, ancestors}, nil
}

func publishRestoredBranchLineage(
	sysCtx context.Context, bh BackgroundExec, receipt *cloneReceipt, history preparedRestitch, state *restoreBranchHistory,
) error {
	lineage, directProtection, ancestors := history.lineage, history.protection, history.ancestors
	// The surrounding restore transaction holds the catalog lock until
	// commit. Share a single refreshed view across its physical tables.
	if state.lockedLineage == nil {
		current, err := lockRestoredBranchLineageDAG(sysCtx, bh)
		if err != nil {
			return err
		}
		state.lockedLineage = current
	}
	current := state.lockedLineage
	metadataInserts, protections, err := reconcileRestoredBranchLineage(
		sysCtx, bh, receipt, lineage, directProtection, ancestors, current,
	)
	if err != nil {
		return err
	}

	// All historical/current reads and validation finish before publication.
	// Insert missing ancestors top-down, then the restored direct edge and its
	// protection, all through the existing restore transaction.
	for i := len(metadataInserts) - 1; i >= 0; i-- {
		metadata := metadataInserts[i]
		insertSQL := restoredBranchLineageInsertSQL(metadata.TableID, &restoredBranchLineage{
			parentTableID: metadata.PTableID,
			cloneTS:       metadata.CloneTS,
			creator:       metadata.Creator,
			level:         metadata.Level,
		}, metadata.TableDeleted)
		bh.ClearExecResultSet()
		if err = bh.Exec(sysCtx, insertSQL); err != nil {
			return err
		}
		current[metadata.TableID] = []databranchutils.DataBranchMetadata{metadata}
	}
	bh.ClearExecResultSet()
	if err = bh.Exec(sysCtx, restoredBranchLineageInsertSQL(receipt.dstTableID, lineage, false)); err != nil {
		return err
	}
	current[receipt.dstTableID] = []databranchutils.DataBranchMetadata{{
		TableID: receipt.dstTableID, PTableID: lineage.parentTableID, CloneTS: lineage.cloneTS, Creator: lineage.creator, Level: lineage.level,
	}}
	for _, protection := range protections {
		record := protection.record
		if err = createBranchProtectSnapshot(sysCtx, nil, bh, &cloneReceipt{
			dstTableID: protection.childTableID, srcTableID: record.objId, snapshotTS: record.ts,
			srcAccountName: record.accountName, srcDb: record.databaseName, srcTbl: record.tableName,
		}); err != nil {
			return err
		}
	}
	return nil
}

// Restore replaces each table with a new physical ID. Keep its historical
// branch edge and retention snapshot in the same transaction as the clone.
func restoreDatabaseBranchLineage(ctx context.Context, bh BackgroundExec, source uint64, at int64, account uint32, table *tableInfo) error {
	state, _ := ctx.Value(restoreBranchHistoryKey{}).(*restoreBranchHistory)
	if state == nil || state.branchDatabase != table.dbName || state.dag == nil || !state.dag.Exists(source) {
		return nil
	}
	sysCtx := defines.AttachAccountId(ctx, sysAccountID)
	clone := &cloneReceipt{srcTableID: source, snapshotTS: at}
	history, err := prepareRestoredBranchLineage(sysCtx, bh, clone)
	if err != nil {
		return err
	}
	if history.lineage == nil || history.lineage.creator != uint64(account) {
		return nil
	}
	clone.dstTableID, err = getTableID(ctx, bh, table.dbName, table.tblName)
	if err != nil {
		return err
	}
	return publishRestoredBranchLineage(sysCtx, bh, clone, history, state)
}
