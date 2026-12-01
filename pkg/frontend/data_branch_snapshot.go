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
	"strconv"
	"strings"
	"time"

	"github.com/google/uuid"
	"go.uber.org/zap"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/defines"
	"github.com/matrixorigin/matrixone/pkg/frontend/databranchutils"
	"github.com/matrixorigin/matrixone/pkg/logutil"
	"github.com/matrixorigin/matrixone/pkg/sql/features"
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
	return fmt.Sprintf(
		"select ts, level, account_name, database_name, table_name, obj_id from %s.%s where kind = 'user'",
		catalog.MO_CATALOG, catalog.MO_SNAPSHOTS,
	)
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

func loadHistoricalSources(
	ctx context.Context,
	bh BackgroundExec,
	now time.Time,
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
			sources = append(sources, source)
		}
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
	plan := databranchutils.ComputeAlterLineageCompactionPlan(dag, edges, sources)
	if len(plan.TableIDs) == 0 {
		return nil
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

// withRestoreBranchHistory finds source IDs whose lineage can be disconnected
// by physical recreation. A surviving branch can have forked after the snapshot.
func withRestoreBranchHistory(ctx context.Context, ses *Session, bh BackgroundExec, snapshotTS int64) (context.Context, error) {
	sysCtx := defines.AttachAccountId(ctx, catalog.System_Account)
	bh.ClearExecResultSet()
	defer bh.ClearExecResultSet()
	sql := fmt.Sprintf("select table_id,p_table_id,level from mo_catalog.mo_branch_metadata {MO_TS = %d} "+
		"union all select table_id,p_table_id,level from mo_catalog.mo_branch_metadata", snapshotTS)
	if err := bh.Exec(sysCtx, sql); err != nil {
		if moerr.IsMoErrCode(err, moerr.ErrNoSuchTable) {
			markAll := defines.RestoreBranchHistoryCheck(func(context.Context, uint64, uint64, uint32, string, string) (bool, error) {
				return true, nil
			})
			return context.WithValue(ctx, defines.RestoreBranchHistoryKey{}, markAll), nil
		}
		return ctx, err
	}
	results, err := getResultSet(sysCtx, bh)
	if err != nil {
		return ctx, err
	}
	ids := make(map[uint64]struct{})
	rebuilds := make(map[uint64][]uint64)
	for _, result := range results {
		for row := uint64(0); row < result.GetRowCount(); row++ {
			child, err := result.GetUint64(sysCtx, row, 0)
			if err != nil {
				return ctx, err
			}
			parent, err := result.GetUint64(sysCtx, row, 1)
			if err != nil {
				return ctx, err
			}
			level, err := result.GetString(sysCtx, row, 2)
			if err != nil {
				return ctx, err
			}
			if databranchutils.IsRebuildLineageLevel(level) {
				rebuilds[child] = append(rebuilds[child], parent)
				rebuilds[parent] = append(rebuilds[parent], child)
			}
			if databranchutils.IsLiveBranchLevel(level) {
				ids[child] = struct{}{}
				ids[parent] = struct{}{}
			}
		}
	}
	// Follow physical replacements in either direction from known forks.
	// A chain containing only ordinary table rebuilds has no fork evidence.
	pending := make([]uint64, 0, len(ids))
	for id := range ids {
		pending = append(pending, id)
	}
	for i := 0; i < len(pending); i++ {
		for _, id := range rebuilds[pending[i]] {
			if _, seen := ids[id]; !seen {
				ids[id] = struct{}{}
				pending = append(pending, id)
			}
		}
	}
	inLineage := func(physicalID, logicalID uint64) bool {
		_, physical := ids[physicalID]
		_, logical := ids[logicalID]
		return physical || logicalID != 0 && logical
	}
	// Restore can drop whole databases before planning their replacement
	// tables. Resolve the previous destination in the pre-restore view.
	txn := backgroundExecTxnOperator(bh)
	if txn != nil {
		txn = txn.CloneSnapshotOp(txn.SnapshotTS())
	}
	check := defines.RestoreBranchHistoryCheck(func(ctx context.Context, sourceID, sourceLogicalID uint64, accountID uint32, database, table string) (bool, error) {
		if inLineage(sourceID, sourceLogicalID) {
			return true, nil
		}
		if txn == nil {
			return true, nil
		}
		ctx = defines.AttachAccountId(ctx, accountID)
		db, err := ses.GetTxnHandler().GetStorage().Database(ctx, database, txn)
		if moerr.IsMoErrCode(err, moerr.ErrBadDB) || moerr.IsMoErrCode(err, moerr.OkExpectedEOB) {
			return false, nil
		}
		if err != nil {
			return false, err
		}
		rel, err := db.Relation(ctx, table, nil)
		if moerr.IsMoErrCode(err, moerr.ErrNoSuchTable) {
			return false, nil
		}
		if err != nil {
			return false, err
		}
		old := rel.GetTableDef(ctx)
		return inLineage(rel.GetTableID(ctx), old.GetLogicalId()) ||
			old.GetFeatureFlag()&features.BranchHistoryLostOnRestore != 0, nil
	})
	return context.WithValue(ctx, defines.RestoreBranchHistoryKey{}, check), nil
}

// checkRestoredPickHistory handles protected PICK when there is no shared
// ancestor. A restored endpoint can be a new generation of a missing fork
// parent. A parent that still has a live logical identity proves that its fork
// belongs to a different lineage.
func checkRestoredPickHistory(ctx context.Context, ses *Session, bh BackgroundExec, dag *databranchutils.DataBranchDAG, info *branchMetaInfo, tables *tableStuff, sourceFlags, targetFlags uint64) error {
	reject := func() error {
		return moerr.NewNotSupported(ctx, "DATA BRANCH PICK with FAIL or SKIP requires branch history unavailable after restore")
	}
	checkIndependentRoot := func() error {
		source, target := tables.endpointIdentities(ctx, ses)
		src := pickRestoreSide{source, tables.tarRel, info.pathFromLCAToTar, info.pathFromLCAToTarTS}
		dst := pickRestoreSide{target, tables.baseRel, info.pathFromLCAToBase, info.pathFromLCAToBaseTS}
		var independent bool
		switch {
		case targetFlags&features.BranchRestoreFlags == 0:
			independent = independentPickEndpointCreatedAfterRestore(ctx, ses, bh, dag, src, dst)
		case sourceFlags&features.BranchRestoreFlags == 0:
			independent = independentPickEndpointCreatedAfterRestore(ctx, ses, bh, dag, dst, src)
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		if independent {
			return nil
		}
		return reject()
	}
	if (sourceFlags|targetFlags)&features.BranchHistoryLostOnRestore != 0 {
		return checkIndependentRoot()
	}

	var parents []uint64
	addParents := func(path []uint64, lineageOnly []bool) {
		for i := 1; i < len(path); i++ {
			if !lineageOnly[i] {
				parents = append(parents, path[i-1])
			}
		}
	}
	if sourceFlags&features.RestoredTable != 0 {
		addParents(info.pathFromLCAToBase, info.pathFromLCAToBaseLineageOnly)
	}
	if targetFlags&features.RestoredTable != 0 {
		addParents(info.pathFromLCAToTar, info.pathFromLCAToTarLineageOnly)
	}
	if len(parents) == 0 {
		return nil
	}

	generations := dag.RebuildGenerations(parents)
	var ids []uint64
	for _, group := range generations {
		ids = append(ids, group...)
	}
	slices.Sort(ids)
	ids = slices.Compact(ids)
	literals := make([]string, len(ids))
	for i, id := range ids {
		literals[i] = strconv.FormatUint(id, 10)
	}
	list := strings.Join(literals, ",")
	sysCtx := defines.AttachAccountId(ctx, catalog.System_Account)
	defer bh.ClearExecResultSet()
	sql := fmt.Sprintf("select rel_id,coalesce(rel_logical_id,rel_id) from mo_catalog.mo_tables "+
		"where rel_id in (%s) or rel_logical_id in (%s)", list, list)
	results, err := historicalLineageQuery(sysCtx, bh, sql)
	if err != nil {
		return err
	}
	live := make(map[uint64]struct{}, len(ids))
	for _, result := range results {
		for row := uint64(0); row < result.GetRowCount(); row++ {
			for col := uint64(0); col < 2; col++ {
				id, err := result.GetUint64(sysCtx, row, col)
				if err != nil {
					return err
				}
				live[id] = struct{}{}
			}
		}
	}
	for _, group := range generations {
		if !slices.ContainsFunc(group, func(id uint64) bool {
			_, ok := live[id]
			return ok
		}) {
			return checkIndependentRoot()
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

// Prove that the independent logical root was created after the restored
// lineage. A fork inherits restore flags and can be newer than either root.
func independentPickEndpointCreatedAfterRestore(
	ctx context.Context, ses *Session, bh BackgroundExec, dag *databranchutils.DataBranchDAG,
	restored, independent pickRestoreSide,
) bool {
	handler := ses.GetTxnHandler()
	txn := handler.GetTxn()
	snapshot := types.TimestampToTS(txn.SnapshotTS())
	root, rootOwner, rootSnapshot, err := pickRestoreLineageRoot(ctx, ses, bh, dag, independent, snapshot)
	if err != nil || root == nil {
		return false
	}
	rootCtx := identityCtx(ctx, rootOwner)
	originalID := root.GetTableDef(rootCtx).GetLogicalId()
	if originalID == 0 {
		return false
	}
	// The latest physical generation's creation time is not the logical
	// root's creation time. In particular, a root created and rebuilt in
	// one transaction might have no committed original catalog row.
	created, err := readOriginalTableCatalogCommitTS(rootCtx, ses, rootOwner, root, originalID, rootSnapshot)
	if err != nil || created.IsEmpty() {
		return false
	}

	restoredCtx := identityCtx(ctx, restored.owner)
	restoredID := restored.rel.GetTableID(restoredCtx)
	key := packMoTablesCPKey(restored.owner.account, restored.rel.GetTableDef(restoredCtx).GetDbName(), restored.rel.GetTableName())
	visible, _, err := readTableCatalogCommitTS(restoredCtx, ses, restoredID, snapshot, key)
	if err != nil || visible.IsEmpty() || !visible.LT(&created) {
		anchor, anchorOwner, anchorSnapshot, err := pickRestoreLineageRoot(ctx, ses, bh, dag, restored, snapshot)
		if err != nil || anchor == nil {
			return false
		}
		anchorDef := anchor.GetTableDef(identityCtx(ctx, anchorOwner))
		if anchorDef.GetFeatureFlag()&features.RestoredTable == 0 {
			return false
		}

		// A retained fork snapshot can prove the restored root existed
		// before the independent table, even if the root had already
		// been dropped by the time the independent table was created.
		if anchorSnapshot.IsEmpty() || !anchorSnapshot.LT(&created) {
			// The retained path starts in the restored lineage. Include its
			// original logical ID because an unprotected COPY may have left no
			// physical edge. A read at the earlier snapshot can then find the
			// generation that existed before the independent root was created.
			predecessors := slices.Clone(restored.path[:len(restored.path)-1])
			if id := anchorDef.GetLogicalId(); id != 0 && id != restoredID && !slices.Contains(predecessors, id) {
				predecessors = append(predecessors, id)
			}
			sysCtx := defines.AttachAccountId(ctx, catalog.System_Account)
			before := created.Prev()
			visible, _, err = readTableCatalogCommitTS(sysCtx, ses, restoredID, before, nil, predecessors...)
			if err != nil || visible.IsEmpty() || !visible.LT(&created) {
				logicalID := anchorDef.GetLogicalId()
				if logicalID == 0 {
					return false
				}
				// Successive unprotected rebuilds can omit an intermediate
				// physical generation from the DAG. At this snapshot, its
				// stable logical ID still identifies the restored root.
				defer bh.ClearExecResultSet()
				query := fmt.Sprintf("select 1 from mo_catalog.mo_tables {MO_TS = '%s'} "+
					"where account_id = %d and rel_logical_id = %d limit 1", before.ToString(), anchorOwner.account, logicalID)
				rows, err := historicalLineageQuery(sysCtx, bh, query)
				if err != nil || !execResultArrayHasData(rows) {
					return false
				}
			}
		}
	}

	// A system-account restore can replace the global branch catalog without
	// recreating the other accounts' tables. Trust the missing branch edge
	// only if the current catalog already existed when this table was created.
	sysCtx := defines.AttachAccountId(ctx, catalog.System_Account)
	db, err := handler.GetStorage().Database(sysCtx, catalog.MO_CATALOG, txn)
	if err != nil {
		return false
	}
	metadata, err := db.Relation(sysCtx, catalog.MO_BRANCH_METADATA, nil)
	if err != nil {
		return false
	}
	key = packMoTablesCPKey(catalog.System_Account, catalog.MO_CATALOG, catalog.MO_BRANCH_METADATA)
	catalogVisible, _, err := readTableCatalogCommitTS(sysCtx, ses, metadata.GetTableID(sysCtx), snapshot, key)
	return err == nil && !catalogVisible.IsEmpty() && catalogVisible.LT(&created)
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
	for _, at := range []types.TS{snapshot, forkSnapshot} {
		if at.IsEmpty() {
			continue
		}
		rel, owner, err := openAt(at)
		if rel != nil || err != nil {
			return rel, owner, at, err
		}
	}
	if !forkSnapshot.IsEmpty() && forkSnapshot.LT(&snapshot) {
		// A same-transaction parent is first visible at the child's
		// creation commit, after the recorded fork snapshot.
		created, err := getTableCreationCommitTSByCollectChanges(
			sysCtx, ses, catalog.System_Account, nil, childID, snapshot, forkSnapshot.Next(), false, true,
		)
		if err != nil {
			return nil, branchIdentity{}, types.TS{}, err
		}
		rel, owner, err := openAt(created)
		if rel != nil || err != nil {
			return rel, owner, created, err
		}
	}
	return nil, branchIdentity{}, types.TS{}, moerr.NewInternalErrorNoCtxf("cannot find catalog owner for PICK root table %d", tableID)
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
	forkCtx := context.WithValue(sysCtx, defines.BranchForkKeyAccess{}, true)
	return databranchutils.ReclaimBranchForkKeys(plan.SnapshotNames, func(sql string) error {
		bh.ClearExecResultSet()
		return bh.Exec(forkCtx, sql)
	})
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

// createBranchProtectSnapshot inserts a `kind='branch'` row into mo_snapshots
// that pins the parent table at the edge's clone_ts. It must run inside the
// same background-executor txn that produced the matching
// mo_branch_metadata row so both inserts commit or roll back together
// (§5.2).
//
// It is a no-op for clone receipts whose ids were never populated (e.g.
// restore-time clones that bypassed the branch-metadata hook). This mirrors
// updateBranchMetaTable's short-circuit behaviour.
func createBranchProtectSnapshot(
	ctx context.Context,
	ses *Session,
	bh BackgroundExec,
	receipt *cloneReceipt,
) error {
	if receipt == nil || receipt.dstTableID == 0 || receipt.srcTableID == 0 {
		return nil
	}

	parentAccountName, err := getBranchParentAccountName(ctx, bh, receipt)
	if err != nil {
		return err
	}

	newUUID, err := uuid.NewV7()
	if err != nil {
		return err
	}

	sname := branchSnapshotName(receipt.dstTableID)
	// Branch protect snapshots are written with kind='branch' directly so
	// they are never visible as kind='user' — not even transiently. The
	// existing insertIntoMoSnapshots format does not carry the kind column
	// (it relies on the 'user' default), so this path uses its own insert.
	//
	// String values are quoted via quoteSQLStringLiteral to escape any
	// embedded quotes. Although these identifiers have passed through the
	// MO parser, they may contain apostrophes when backtick-quoted (e.g.,
	// `table'name` is a legal identifier that contains a literal apostrophe).
	insertSQL := fmt.Sprintf(
		`insert into %s.%s(snapshot_id, sname, ts, level, account_name, database_name, table_name, obj_id, kind) `+
			`values (%s, %s, %d, %s, %s, %s, %s, %d, %s)`,
		catalog.MO_CATALOG, catalog.MO_SNAPSHOTS,
		quoteSQLStringLiteral(newUUID.String()),
		quoteSQLStringLiteral(sname),
		receipt.snapshotTS,
		quoteSQLStringLiteral(dataBranchLevel_Table),
		quoteSQLStringLiteral(parentAccountName),
		quoteSQLStringLiteral(receipt.srcDb),
		quoteSQLStringLiteral(receipt.srcTbl),
		receipt.srcTableID,
		quoteSQLStringLiteral(branchSnapshotKind),
	)

	// Execute as sys so the row can be written into the parent's account
	// regardless of the caller tenant. Runs under the same BackgroundExec
	// txn wrap, so it commits atomically with the surrounding CLONE +
	// mo_branch_metadata insert (§5.2).
	sysCtx := defines.AttachAccountId(ctx, sysAccountID)
	bh.ClearExecResultSet()
	if err := bh.Exec(sysCtx, insertSQL); err != nil {
		return err
	}

	logutil.Info(
		"DataBranch-ProtectSnapshot-Create",
		zap.Uint64("child_tid", receipt.dstTableID),
		zap.Uint64("parent_tid", receipt.srcTableID),
		zap.String("parent_account", parentAccountName),
		zap.Int64("clone_ts", receipt.snapshotTS),
	)
	_ = ses
	return nil
}
