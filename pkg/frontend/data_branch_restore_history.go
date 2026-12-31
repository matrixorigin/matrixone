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

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/defines"
	"github.com/matrixorigin/matrixone/pkg/frontend/databranchutils"
	"github.com/matrixorigin/matrixone/pkg/sql/compile"
	"github.com/matrixorigin/matrixone/pkg/sql/plan"
	"github.com/matrixorigin/matrixone/pkg/util/fault"
	"github.com/matrixorigin/matrixone/pkg/vm/engine"
)

type restoreBranchHistoryKey struct{}

type restoreBranchHistory struct {
	branchDatabase string
	lockedLineage  map[uint64][]databranchutils.DataBranchMetadata
	dag            *databranchutils.DataBranchDAG
	session        FeSession
	snapshot       types.TS
	tables         []restoredBranchTable
}

func withRestoreBranchHistory(ctx context.Context, bh BackgroundExec, snapshotTS int64) (context.Context, error) {
	defer bh.ClearExecResultSet()
	state := &restoreBranchHistory{snapshot: types.BuildTS(snapshotTS, 0)}
	if back, ok := bh.(*backExec); ok {
		state.session = back.backSes
	}
	sysCtx := defines.AttachAccountId(ctx, catalog.System_Account)
	results, err := historicalLineageQuery(sysCtx, bh, fmt.Sprintf(
		"select table_id,p_table_id,level,clone_ts from mo_catalog.mo_branch_metadata {MO_TS = %d}", snapshotTS))
	if err != nil {
		if !restoreBranchHistoryUnavailable(err) && !moerr.IsMoErrCode(err, moerr.ErrNoSuchTable) {
			return ctx, err
		}
		// Older snapshots can retain tenant data after the branch catalog's
		// objects have expired. A nil DAG records unknown history.
		return context.WithValue(ctx, restoreBranchHistoryKey{}, state), nil
	}
	var rows []databranchutils.DataBranchMetadata
	for _, result := range results {
		for row := uint64(0); row < result.GetRowCount(); row++ {
			id, err := result.GetUint64(sysCtx, row, 0)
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
			ts, err := result.GetInt64(sysCtx, row, 3)
			if err != nil {
				return ctx, err
			}
			rebuild, clears := databranchutils.IsRebuildLineageLevel(level), databranchutils.IsTruncateLineageLevel(level)
			rows = append(rows, databranchutils.DataBranchMetadata{
				TableID: id, PTableID: parent, CloneTS: ts,
				Level: level, LineageOnly: rebuild, ClearsRows: clears,
			})
		}
	}
	state.dag = databranchutils.NewDAG(rows)
	return context.WithValue(ctx, restoreBranchHistoryKey{}, state), nil
}

func restoreBranchHistoryUnavailable(err error) bool {
	return moerr.IsMoErrCode(err, moerr.ErrFileNotFound) || moerr.IsMoErrCode(err, moerr.ErrStaleRead)
}

type pickRestoreOrigin struct {
	root    uint64
	present bool
}

// Origins are keyed by logical ID. A present entry with root 0 marks an
// unknown origin, including one whose historical record could not be read.
func readBranchRestoreOrigins(ctx context.Context, bh BackgroundExec, at types.TS, ids ...uint64) ([]pickRestoreOrigin, error) {
	byID, err := readBranchRestoreOriginsByID(ctx, bh, at, ids)
	if err != nil {
		return nil, err
	}
	origins := make([]pickRestoreOrigin, len(ids))
	for i, id := range ids {
		origins[i] = byID[id]
	}
	return origins, nil
}

const restoreHistoryBatchSize = 256

// Exercise partial history loss across real batches even in a small catalog.
func restoreHistoryBatchLimit(ctx context.Context) int {
	if n, _, ok := fault.TriggerFaultWithContext(ctx, "restore-history-batch-size"); ok && n > 0 && n < restoreHistoryBatchSize {
		return int(n)
	}
	return restoreHistoryBatchSize
}

func readBranchRestoreOriginsByID(ctx context.Context, bh BackgroundExec, at types.TS, ids []uint64) (map[uint64]pickRestoreOrigin, error) {
	ctx = defines.AttachAccountId(ctx, catalog.System_Account)
	defer bh.ClearExecResultSet()
	var snapshot string
	if !at.IsEmpty() {
		snapshot = fmt.Sprintf(" {MO_TS = '%s'}", at.ToString())
	}
	origins := make(map[uint64]pickRestoreOrigin, len(ids))
	for chunk := range slices.Chunk(ids, restoreHistoryBatchLimit(ctx)) {
		results, err := historicalLineageQuery(ctx, bh, fmt.Sprintf(
			"select logical_id,root_logical_id from mo_catalog.%s%s where logical_id in (%s)",
			catalog.MO_BRANCH_ORIGIN, snapshot, restoreHistoryIDList(chunk)))
		if id, _, inject := fault.TriggerFaultWithContext(ctx, "restore-origin-history-gap"); !at.IsEmpty() && err == nil && inject && uint64(id) == chunk[0] {
			err = moerr.NewFileNotFound(ctx, "branch origin history")
		}
		if err != nil {
			if ctxErr := ctx.Err(); ctxErr != nil {
				return nil, ctxErr
			}
			if !at.IsEmpty() && moerr.IsMoErrCode(err, moerr.ErrNoSuchTable) {
				// A snapshot may predate the origin catalog.
				return origins, nil
			}
			if !at.IsEmpty() && restoreBranchHistoryUnavailable(err) {
				// An unread batch cannot prove that any ID had no origin.
				for _, id := range chunk {
					origins[id] = pickRestoreOrigin{present: true}
				}
				continue
			}
			return nil, err
		}
		for _, result := range results {
			for row := uint64(0); row < result.GetRowCount(); row++ {
				id, err := result.GetUint64(ctx, row, 0)
				if err != nil {
					return nil, err
				}
				root, err := result.GetUint64(ctx, row, 1)
				if err != nil {
					return nil, err
				}
				origins[id] = pickRestoreOrigin{root: root, present: true}
			}
		}
	}
	return origins, nil
}

func restoreHistoryIDList(ids []uint64) string {
	formatted := make([]string, len(ids))
	for i, id := range ids {
		formatted[i] = strconv.FormatUint(id, 10)
	}
	return strings.Join(formatted, ",")
}

func writeBranchRestoreOrigins(ctx context.Context, bh BackgroundExec, values []string) error {
	if len(values) == 0 {
		return nil
	}
	defer bh.ClearExecResultSet()
	bh.ClearExecResultSet()
	return bh.Exec(defines.AttachAccountId(ctx, catalog.System_Account), fmt.Sprintf(
		"insert into mo_catalog.%s (logical_id,root_logical_id) values %s",
		catalog.MO_BRANCH_ORIGIN, strings.Join(values, ",")))
}

func executeRestoreTableClone(ctx context.Context, database string, execute func(context.Context) error) (*compile.RestoreCloneReceipt, error) {
	_, enabled := ctx.Value(restoreBranchHistoryKey{}).(*restoreBranchHistory)
	if !enabled || slices.Contains(catalog.SystemDatabases, database) {
		return nil, execute(ctx)
	}
	var receipt compile.RestoreCloneReceipt
	if err := execute(compile.WithRestoreCloneReceipt(ctx, &receipt)); err != nil {
		return nil, err
	}
	return &receipt, nil
}

// Record the source bound by the successful clone and resolve its target in
// the same transaction.
func recordRestoredBranchOrigin(ctx context.Context, bh BackgroundExec,
	targetAccount uint32, database, table string, receipt *compile.RestoreCloneReceipt,
) error {
	if receipt == nil {
		return nil
	}
	source := restoreTableIdentity{physical: receipt.SourcePhysicalID, logical: receipt.SourceLogicalID}
	if source.logical == 0 || source.physical == 0 {
		return moerr.NewInternalError(ctx, "restore branch history: missing clone source identity")
	}
	state := ctx.Value(restoreBranchHistoryKey{}).(*restoreBranchHistory)
	target, err := readRestoredTargetLogicalID(ctx, bh, targetAccount, database, table)
	if err != nil {
		return err
	}

	if target == 0 {
		return moerr.NewInternalError(ctx, "restore branch history: missing target identity")
	}
	state.tables = append(state.tables, restoredBranchTable{source: source, target: target})
	return nil
}

type restoredBranchTable struct {
	source restoreTableIdentity
	target uint64
}

// Flush just before the owning RESTORE transaction commits. At this point the
// individual CLONE plans have supplied the historical IDs for every table.
func flushRestoredBranchOrigins(ctx context.Context, bh BackgroundExec) error {
	state, ok := ctx.Value(restoreBranchHistoryKey{}).(*restoreBranchHistory)
	if !ok || len(state.tables) == 0 {
		return nil
	}
	ids := make([]uint64, 0, len(state.tables))
	for _, table := range state.tables {
		ids = append(ids, table.source.logical)
	}
	slices.Sort(ids)
	ids = slices.Compact(ids)
	previous, err := readBranchRestoreOriginsByID(ctx, bh, state.snapshot, ids)
	if err != nil {
		return err
	}

	roots := make([]uint64, len(state.tables))
	forks := make(map[restoreBranchFork][]int)
	for i, table := range state.tables {
		if origin := previous[table.source.logical]; origin.present {
			roots[i] = origin.root
		} else if state.dag != nil {
			root, fork := restoredBranchRoot(state.dag, table.source)
			roots[i] = root
			if fork.parent != 0 {
				forks[fork] = append(forks[fork], i)
			}
		}
	}
	if len(forks) != 0 {
		resolved, err := resolveRestoredForkOrigins(ctx, bh, state, forks)
		if err != nil {
			return err
		}
		for fork, root := range resolved {
			for _, i := range forks[fork] {
				roots[i] = root
			}
		}
	}
	values := make([]string, 0, len(state.tables))
	for i, table := range state.tables {
		// Keep root 0 for missing history so a bounded PICK never treats
		// the restored table as a proven independent root.
		values = append(values, fmt.Sprintf("(%d,%d)", table.target, roots[i]))
	}
	for chunk := range slices.Chunk(values, restoreHistoryBatchLimit(ctx)) {
		if err := writeBranchRestoreOrigins(ctx, bh, chunk); err != nil {
			return err
		}
	}
	return nil
}

type restoreTableIdentity struct {
	physical uint64
	logical  uint64
}

func readRestoredTargetLogicalID(ctx context.Context, bh BackgroundExec, account uint32, database, table string) (uint64, error) {
	defer bh.ClearExecResultSet()
	ctx = defines.AttachAccountId(ctx, account)
	query := fmt.Sprintf("select coalesce(nullif(rel_logical_id,0),rel_id) from mo_catalog.mo_tables where account_id = %d and reldatabase = %s and relname = %s",
		account, quoteSQLStringLiteral(database), quoteSQLStringLiteral(table))
	rows, err := getStringColsList(ctx, bh, query, 0)
	if err != nil {
		return 0, err
	}
	if len(rows) != 1 {
		return 0, moerr.NewInternalErrorf(ctx, "restore branch history: expected one target identity for %s.%s, found %d", database, table, len(rows))
	}
	return parseCatalogID(rows[0], 1)
}

type restoreBranchFork struct {
	parent uint64
	child  uint64
	at     types.TS
}

func restoredBranchRoot(dag *databranchutils.DataBranchDAG, source restoreTableIdentity) (uint64, restoreBranchFork) {
	lineageID := source.physical
	if !dag.Exists(lineageID) {
		lineageID = source.logical
		if !dag.Exists(lineageID) {
			return source.logical, restoreBranchFork{}
		}
	}
	path, times, ok := dag.PathFromRoot(lineageID)
	if !ok {
		// The source has lineage, but we cannot prove its root.
		return 0, restoreBranchFork{}
	}
	for i := 1; i < len(path); i++ {
		if !dag.IsLineageOnly(path[i]) {
			return 0, restoreBranchFork{parent: path[i-1], child: path[i], at: types.BuildTS(times[i], 0)}
		}
	}
	return source.logical, restoreBranchFork{}
}

type restoredForkParent struct {
	logical uint64
	at      types.TS
}

// The first two rounds use ordinary catalog snapshots. Only unresolved
// same-transaction forks need the shared creation-time history replay.
func resolveRestoredForkOrigins(ctx context.Context, bh BackgroundExec, state *restoreBranchHistory,
	forks map[restoreBranchFork][]int,
) (map[restoreBranchFork]uint64, error) {
	ctx = defines.AttachAccountId(ctx, catalog.System_Account)
	defer bh.ClearExecResultSet()
	parents := make(map[restoreBranchFork]restoredForkParent, len(forks))
	readAt := func(groups map[types.TS][]restoreBranchFork) error {
		for at, group := range groups {
			ids := make([]uint64, 0, len(group))
			for _, fork := range group {
				ids = append(ids, fork.parent)
			}
			slices.Sort(ids)
			ids = slices.Compact(ids)
			found, err := readRestoredForkParents(ctx, bh, at, ids)
			if err != nil {
				return err
			}
			for _, fork := range group {
				if id := found[fork.parent]; id != 0 {
					parents[fork] = restoredForkParent{logical: id, at: at}
				}
			}
		}
		return nil
	}
	atSnapshot := make([]restoreBranchFork, 0, len(forks))
	for fork := range forks {
		atSnapshot = append(atSnapshot, fork)
	}
	if err := readAt(map[types.TS][]restoreBranchFork{state.snapshot: atSnapshot}); err != nil {
		return nil, err
	}
	atFork := make(map[types.TS][]restoreBranchFork)
	for fork := range forks {
		if _, found := parents[fork]; !found && !fork.at.IsEmpty() && fork.at != state.snapshot {
			atFork[fork.at] = append(atFork[fork.at], fork)
		}
	}
	if err := readAt(atFork); err != nil {
		return nil, err
	}
	after := make(map[uint64]types.TS)
	for fork := range forks {
		if _, found := parents[fork]; !found && !fork.at.IsEmpty() && fork.at.LT(&state.snapshot) {
			if prev, found := after[fork.child]; !found || fork.at.LT(&prev) {
				after[fork.child] = fork.at
			}
		}
	}
	if state.session != nil && len(after) != 0 {
		created, err := collectRestoreForkCreationTimes(ctx, state.session, state.snapshot, after)
		if err != nil && !restoreBranchHistoryUnavailable(err) && !moerr.IsMoErrCode(err, moerr.ErrNoSuchTable) {
			return nil, err
		}
		atCreation := make(map[types.TS][]restoreBranchFork)
		for fork := range forks {
			at := created[fork.child]
			if _, found := parents[fork]; !found && !fork.at.IsEmpty() && at.GT(&fork.at) {
				atCreation[at] = append(atCreation[at], fork)
			}
		}
		if err := readAt(atCreation); err != nil {
			return nil, err
		}
	}

	byTime := make(map[types.TS][]uint64)
	for _, parent := range parents {
		if parent.logical != 0 {
			byTime[parent.at] = append(byTime[parent.at], parent.logical)
		}
	}
	prior := make(map[types.TS]map[uint64]pickRestoreOrigin, len(byTime))
	for at, ids := range byTime {
		slices.Sort(ids)
		origins, err := readBranchRestoreOriginsByID(ctx, bh, at, slices.Compact(ids))
		if err != nil {
			return nil, err
		}
		prior[at] = origins
	}
	roots := make(map[restoreBranchFork]uint64, len(parents))
	for fork, parent := range parents {
		if parent.logical == 0 || prior[parent.at] == nil {
			continue
		}
		if origin := prior[parent.at][parent.logical]; origin.present {
			roots[fork] = origin.root
		} else {
			roots[fork] = parent.logical
		}
	}
	return roots, nil
}

func readRestoredForkParents(ctx context.Context, bh BackgroundExec, at types.TS, ids []uint64) (map[uint64]uint64, error) {
	parents := make(map[uint64]uint64, len(ids))
	for chunk := range slices.Chunk(ids, restoreHistoryBatchLimit(ctx)) {
		results, err := historicalLineageQuery(ctx, bh, fmt.Sprintf(
			"select rel_id,coalesce(nullif(rel_logical_id,0),rel_id) from mo_catalog.mo_tables {MO_TS = '%s'} where rel_id in (%s)",
			at.ToString(), restoreHistoryIDList(chunk)))
		if id, time, inject := fault.TriggerFaultWithContext(ctx, "restore-fork-parent-history-gap"); err == nil &&
			inject && uint64(id) == chunk[0] && (time == "" || time == at.ToString()) {
			err = moerr.NewFileNotFound(ctx, "fork parent history")
		}
		if ctxErr := ctx.Err(); ctxErr != nil {
			return nil, ctxErr
		}
		if err != nil {
			if restoreBranchHistoryUnavailable(err) {
				// Keep verified parents from completed batches. Unresolved
				// IDs can still be verified at another catalog timestamp.
				continue
			}
			return nil, err
		}
		for _, result := range results {
			for row := uint64(0); row < result.GetRowCount(); row++ {
				id, err := result.GetUint64(ctx, row, 0)
				if err != nil {
					return nil, err
				}
				logical, err := result.GetUint64(ctx, row, 1)
				if err != nil {
					return nil, err
				}
				parents[id] = logical
			}
		}
	}
	return parents, nil
}

// lookupPickForkParent tries the same historical views as batched restore.
// A parent created in the fork transaction first appears at the child's commit.
func lookupPickForkParent(ctx context.Context, ses FeSession, bh BackgroundExec,
	parentID, childID uint64, snapshot, forkSnapshot types.TS,
) (uint64, error) {
	ctx = defines.AttachAccountId(ctx, catalog.System_Account)
	defer bh.ClearExecResultSet()
	lookup := func(at types.TS) (uint64, error) {
		found, err := readRestoredForkParents(ctx, bh, at, []uint64{parentID})
		return found[parentID], err
	}
	if !snapshot.IsEmpty() {
		if id, err := lookup(snapshot); id != 0 || err != nil {
			return id, err
		}
	}
	if !forkSnapshot.IsEmpty() && forkSnapshot != snapshot {
		if id, err := lookup(forkSnapshot); id != 0 || err != nil {
			return id, err
		}
	}
	if ses != nil && !forkSnapshot.IsEmpty() && forkSnapshot.LT(&snapshot) {
		created, err := getTableCreationCommitTSByCollectChanges(
			ctx, ses, childID, snapshot, forkSnapshot.Next(), nil, false, true,
		)
		if ctxErr := ctx.Err(); ctxErr != nil {
			return 0, ctxErr
		}
		if restoreBranchHistoryUnavailable(err) || moerr.IsMoErrCode(err, moerr.ErrNoSuchTable) {
			return 0, nil
		}
		if err != nil {
			return 0, err
		}
		if created.GT(&forkSnapshot) {
			return lookup(created)
		}
	}
	return 0, nil
}

type pickRestoreSide struct {
	owner branchIdentity
	rel   engine.Relation
	path  []uint64
	times []types.TS
}

func checkRestoredPickHistory(ctx context.Context, ses *Session, bh BackgroundExec, dag *databranchutils.DataBranchDAG,
	source, target pickRestoreSide, sourceOrigin, targetOrigin pickRestoreOrigin,
) error {
	srcID, dstID := sourceOrigin.root, targetOrigin.root
	if !sourceOrigin.present {
		srcID = pickLogicalRoot(ctx, ses, bh, dag, source)
	}
	if !targetOrigin.present {
		dstID = pickLogicalRoot(ctx, ses, bh, dag, target)
	}
	independent := srcID != 0 && dstID != 0 && srcID != dstID
	if !independent {
		switch {
		case sourceOrigin.present && srcID == 0 && !targetOrigin.present && dstID != 0:
			independent = newPickRootAfterRestore(ctx, ses, bh, dag, target, source)
		case targetOrigin.present && dstID == 0 && !sourceOrigin.present && srcID != 0:
			independent = newPickRootAfterRestore(ctx, ses, bh, dag, source, target)
		}
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if !independent {
		return moerr.NewNotSupported(ctx, "DATA BRANCH PICK with FAIL or SKIP requires branch history unavailable after restore")
	}
	return nil
}

// newPickRootAfterRestore proves independence without recovering the restored
// table's old root. The other endpoint must trace back through physical
// replacements to its own original table, created after the restored logical
// table was visible.
func newPickRootAfterRestore(ctx context.Context, ses *Session, bh BackgroundExec, dag *databranchutils.DataBranchDAG,
	independent, restored pickRestoreSide,
) bool {
	independentCtx := identityCtx(ctx, independent.owner)
	def := independent.rel.GetTableDef(independentCtx)
	root := plan.SnapshotTableID(def)
	// A truncated or missing rebuild chain cannot prove the original root,
	// and a logical fork can inherit data from the restored lineage.
	if len(independent.path) == 0 || independent.path[0] != root {
		return false
	}
	for _, child := range independent.path[1:] {
		if !dag.IsLineageOnly(child) {
			return false
		}
	}

	handler := ses.GetTxnHandler()
	txn := handler.GetTxn()
	snapshot := types.TimestampToTS(txn.SnapshotTS())
	var created types.TS
	var original bool
	if len(independent.path) == 1 {
		key := packMoTablesCPKey(independent.owner.account, def.GetDbName(), independent.rel.GetTableName())
		var err error
		created, original, err = readTableCatalogCommitTS(independentCtx, ses, root, snapshot, key)
		if err != nil {
			return false
		}
	}
	if !original {
		// DDL can replace the original catalog row. Only its version-zero
		// insert proves when the independent table was created.
		lowerBound, err := getDatabaseCreatedTimeLowerBound(independentCtx, ses, independent.owner, independent.rel, snapshot, nil)
		if err != nil {
			return false
		}
		created, err = getTableCreationCommitTSByCollectChanges(
			independentCtx, ses, root, snapshot, lowerBound,
			packMoDatabaseCPKey(independent.owner.account, def.GetDbName()), false, true,
		)
		if err != nil {
			return false
		}
	}
	if created.IsEmpty() {
		return false
	}

	// Absence of a fork edge only proves independence if the live branch
	// catalog already existed when the candidate root was created.
	sysCtx := defines.AttachAccountId(ctx, catalog.System_Account)
	db, err := handler.GetStorage().Database(sysCtx, catalog.MO_CATALOG, txn)
	if err != nil {
		return false
	}
	metadata, err := db.Relation(sysCtx, catalog.MO_BRANCH_METADATA, nil)
	if err != nil {
		return false
	}
	key := packMoTablesCPKey(catalog.System_Account, catalog.MO_CATALOG, catalog.MO_BRANCH_METADATA)
	visible, _, err := readTableCatalogCommitTS(sysCtx, ses, metadata.GetTableID(sysCtx), snapshot, key)
	if err != nil || visible.IsEmpty() || !visible.LT(&created) {
		return false
	}

	// A physical replacement may have changed the table ID since creation.
	// Compare the same owner's stable logical ID at the earlier snapshot.
	restoredCtx := identityCtx(ctx, restored.owner)
	logical := plan.SnapshotTableID(restored.rel.GetTableDef(restoredCtx))
	defer bh.ClearExecResultSet()
	rows, err := historicalLineageQuery(sysCtx, bh, fmt.Sprintf(
		"select 1 from mo_catalog.mo_tables {MO_TS = '%s'} where account_id=%d and rel_logical_id=%d limit 1",
		created.Prev().ToString(), restored.owner.account, logical))
	return err == nil && execResultArrayHasData(rows)
}

func pickLogicalRoot(ctx context.Context, ses *Session, bh BackgroundExec, dag *databranchutils.DataBranchDAG, side pickRestoreSide) uint64 {
	for i := 1; i < len(side.path); i++ {
		if dag.IsLineageOnly(side.path[i]) {
			continue
		}
		snapshot := types.TimestampToTS(ses.GetTxnHandler().GetTxn().SnapshotTS())
		logical, err := lookupPickForkParent(
			ctx, ses, bh, side.path[i-1], side.path[i], snapshot, side.times[i])
		if err != nil {
			return 0
		}
		return logical
	}
	// COPY ALTER can replace the first physical generation before it commits.
	// The live table definition still carries the independent logical root.
	return plan.SnapshotTableID(side.rel.GetTableDef(identityCtx(ctx, side.owner)))
}
