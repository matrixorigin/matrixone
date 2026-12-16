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
	"github.com/matrixorigin/matrixone/pkg/vm/engine"
)

func restoreBranchHistoryUnavailable(err error) bool {
	return moerr.IsMoErrCode(err, moerr.ErrFileNotFound) || moerr.IsMoErrCode(err, moerr.ErrStaleRead)
}

type pickRestoreOrigin struct {
	root     uint64
	present  bool
	boundary uint64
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

func readBranchRestoreOriginsByID(ctx context.Context, bh BackgroundExec, at types.TS, ids []uint64) (map[uint64]pickRestoreOrigin, error) {
	ctx = defines.AttachAccountId(ctx, catalog.System_Account)
	defer bh.ClearExecResultSet()
	var snapshot string
	if !at.IsEmpty() {
		snapshot = fmt.Sprintf(" {MO_TS = '%s'}", at.ToString())
	}
	origins := make(map[uint64]pickRestoreOrigin, len(ids))
	for chunk := range slices.Chunk(ids, restoreHistoryBatchSize) {
		results, err := historicalLineageQuery(ctx, bh, fmt.Sprintf(
			"select logical_id,root_logical_id,boundary_logical_id from mo_catalog.%s%s where logical_id in (%s)",
			catalog.MO_BRANCH_ORIGIN, snapshot, restoreHistoryIDList(chunk)))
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
				boundary, err := result.GetUint64(ctx, row, 2)
				if err != nil {
					return nil, err
				}
				origins[id] = pickRestoreOrigin{root: root, present: true, boundary: boundary}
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
	for batch := range slices.Chunk(values, restoreHistoryBatchSize) {
		if err := bh.Exec(defines.AttachAccountId(ctx, catalog.System_Account), fmt.Sprintf(
			"insert into mo_catalog.%s (logical_id,root_logical_id,boundary_logical_id) values %s",
			catalog.MO_BRANCH_ORIGIN, strings.Join(batch, ","))); err != nil {
			return err
		}
		bh.ClearExecResultSet()
	}
	return nil
}

func readRestoredForkParents(ctx context.Context, bh BackgroundExec, at types.TS, ids []uint64) (map[uint64]uint64, error) {
	parents := make(map[uint64]uint64, len(ids))
	for chunk := range slices.Chunk(ids, restoreHistoryBatchSize) {
		results, err := historicalLineageQuery(ctx, bh, fmt.Sprintf(
			"select rel_id,coalesce(nullif(rel_logical_id,0),rel_id) from mo_catalog.mo_tables {MO_TS = '%s'} where rel_id in (%s)",
			at.ToString(), restoreHistoryIDList(chunk)))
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

type restoreBranchHistoryKey struct{}

type restoreTableIdentity struct {
	physical uint64
	logical  uint64
}

type restoreBranchHistory struct {
	roots    map[restoreTableIdentity]uint64
	restitch map[uint64]preparedRestitch
	values   []string
}

// prepareRestoreBranchHistory materializes provenance before the first DROP can
// take the branch graph lock. Individual restores consume this evidence using
// the identity selected by the actual CLONE. Only current catalog work remains
// after the restore begins writing.
// restoreOriginPath follows provenance only. A replacement that has children
// can appear as a DAG root even though its original generation was a fork.
func restoreOriginPath(dag *databranchutils.DataBranchDAG, source restoreTableIdentity) ([]uint64, []int64, bool) {
	path, times, ok := dag.PathFromRoot(source.physical)
	if !ok && dag.Exists(source.physical) {
		return nil, nil, false
	}
	if source.physical == source.logical || (ok && slices.Contains(path, source.logical)) {
		return path, times, true
	}
	for i := 1; i < len(path); i++ {
		if !dag.IsLineageOnly(path[i]) {
			return path, times, true
		}
	}
	return dag.PathFromRoot(source.logical)
}

func prepareRestoreBranchHistory(ctx context.Context, bh BackgroundExec, snapshotTS int64,
	sourceAccount uint32, cluster bool, database, table string,
) (context.Context, error) {
	defer bh.ClearExecResultSet()
	state := &restoreBranchHistory{
		roots:    make(map[restoreTableIdentity]uint64),
		restitch: make(map[uint64]preparedRestitch),
	}
	at := types.BuildTS(snapshotTS, 0)
	sysCtx := defines.AttachAccountId(ctx, catalog.System_Account)
	sourceCtx := defines.AttachAccountId(ctx, sourceAccount)
	filter := " where relkind = " + quoteSQLStringLiteral(catalog.SystemOrdinaryRel)
	if !cluster {
		filter += fmt.Sprintf(" and account_id = %d", sourceAccount)
	}
	if database != "" {
		filter += " and reldatabase = " + quoteSQLStringLiteral(database)
	}
	if table != "" {
		filter += " and relname = " + quoteSQLStringLiteral(table)
	}
	results, err := historicalLineageQuery(sourceCtx, bh, fmt.Sprintf(
		"select rel_id,coalesce(nullif(rel_logical_id,0),rel_id) from mo_catalog.mo_tables {MO_TS = %d}%s", snapshotTS, filter))
	if err != nil {
		return ctx, err
	}
	physicalToLogical := make(map[uint64]uint64)
	var sources []restoreTableIdentity
	var ids []uint64
	for _, result := range results {
		for row := uint64(0); row < result.GetRowCount(); row++ {
			physical, err := result.GetUint64(sourceCtx, row, 0)
			if err != nil {
				return ctx, err
			}
			logical, err := result.GetUint64(sourceCtx, row, 1)
			if err != nil {
				return ctx, err
			}
			physicalToLogical[physical] = logical
			sources = append(sources, restoreTableIdentity{physical, logical})
			ids = append(ids, logical)
		}
	}
	if len(sources) == 0 {
		return context.WithValue(ctx, restoreBranchHistoryKey{}, state), nil
	}
	previous, err := readBranchRestoreOriginsByID(sysCtx, bh, at, ids)
	if err != nil {
		return ctx, err
	}
	dag, err := readSnapshotBranchDAG(sysCtx, bh, snapshotTS, database != "")
	if err != nil {
		return ctx, err
	}
	type forkParent struct {
		physical uint64
		at       types.TS
	}
	unresolved := make(map[forkParent][]restoreTableIdentity)
	for _, source := range sources {
		if origin := previous[source.logical]; origin.present {
			state.roots[source] = origin.root
			continue
		}
		if dag == nil {
			continue
		}
		path, times, proven := restoreOriginPath(dag, source)
		if !proven {
			continue
		}
		state.roots[source] = source.logical
		for i := 1; i < len(path); i++ {
			if dag.IsLineageOnly(path[i]) {
				continue
			}
			state.roots[source] = 0
			parent := forkParent{path[i-1], types.BuildTS(times[i], 0)}
			unresolved[parent] = append(unresolved[parent], source)
			break
		}
	}

	// Resolve parents still present in the snapshot and then batch the
	// remaining parents at their original fork times.
	parentGroups := map[types.TS][]uint64{at: {}}
	for fork := range unresolved {
		if physicalToLogical[fork.physical] == 0 {
			parentGroups[at] = append(parentGroups[at], fork.physical)
		}
	}
	parents, err := readRestoredForkParents(sysCtx, bh, at, parentGroups[at])
	if err != nil {
		return ctx, err
	}
	for id, logical := range parents {
		physicalToLogical[id] = logical
	}
	clear(parentGroups)
	for fork := range unresolved {
		if physicalToLogical[fork.physical] == 0 && !fork.at.IsEmpty() {
			parentGroups[fork.at] = append(parentGroups[fork.at], fork.physical)
		}
	}
	historicalRoots := make(map[forkParent]uint64)
	for forkTS, physicalIDs := range parentGroups {
		parents, err := readRestoredForkParents(sysCtx, bh, forkTS, physicalIDs)
		if err != nil {
			return ctx, err
		}
		logicalIDs := make([]uint64, 0, len(parents))
		for _, logical := range parents {
			logicalIDs = append(logicalIDs, logical)
		}
		origins, err := readBranchRestoreOriginsByID(sysCtx, bh, forkTS, logicalIDs)
		if err != nil {
			return ctx, err
		}
		for physical, logical := range parents {
			root := restoredForkRoot(dag, physical, logical, origins[logical])
			historicalRoots[forkParent{physical, forkTS}] = root
		}
	}
	parentIDs := make([]uint64, 0, len(unresolved))
	for fork := range unresolved {
		if logical := physicalToLogical[fork.physical]; logical != 0 {
			parentIDs = append(parentIDs, logical)
		}
	}
	parentOrigins, err := readBranchRestoreOriginsByID(sysCtx, bh, at, parentIDs)
	if err != nil {
		return ctx, err
	}
	for fork, tables := range unresolved {
		root := historicalRoots[fork]
		if logical := physicalToLogical[fork.physical]; logical != 0 {
			root = restoredForkRoot(dag, fork.physical, logical, parentOrigins[logical])
		}
		for _, source := range tables {
			state.roots[source] = root
		}
	}
	if database != "" && dag != nil {
		for _, source := range sources {
			if !dag.Exists(source.physical) {
				continue
			}
			receipt := &cloneReceipt{srcTableID: source.physical, snapshotTS: snapshotTS}
			history, err := prepareRestoredBranchLineage(sysCtx, bh, receipt)
			if err != nil {
				return ctx, err
			}
			if history.lineage != nil {
				state.restitch[source.physical] = history
			}
		}
	}
	return context.WithValue(ctx, restoreBranchHistoryKey{}, state), nil
}

// A physical parent with a generation gap may itself descend from a fork.
func restoredForkRoot(dag *databranchutils.DataBranchDAG, physical, logical uint64, origin pickRestoreOrigin) uint64 {
	if origin.present {
		return origin.root
	}
	if physical == logical {
		return logical
	}
	path, _, ok := dag.PathFromRoot(physical)
	if ok && len(path) > 0 && path[0] == logical {
		for _, id := range path[1:] {
			if !dag.IsLineageOnly(id) {
				return 0
			}
		}
		return logical
	}
	return 0
}

func readSnapshotBranchDAG(ctx context.Context, bh BackgroundExec, snapshotTS int64, requireRestitch bool) (*databranchutils.DataBranchDAG, error) {
	results, err := historicalLineageQuery(ctx, bh, fmt.Sprintf(
		"select table_id,p_table_id,clone_ts,level from mo_catalog.%s {MO_TS = %d}", catalog.MO_BRANCH_METADATA, snapshotTS))
	if err != nil {
		// Table and database restore must preserve the active branch DAG.
		if !requireRestitch && ctx.Err() == nil && (restoreBranchHistoryUnavailable(err) || moerr.IsMoErrCode(err, moerr.ErrNoSuchTable)) {
			return nil, nil
		}
		return nil, err
	}
	var rows []databranchutils.DataBranchMetadata
	for _, result := range results {
		for row := uint64(0); row < result.GetRowCount(); row++ {
			id, err := result.GetUint64(ctx, row, 0)
			if err != nil {
				return nil, err
			}
			parent, err := result.GetUint64(ctx, row, 1)
			if err != nil {
				return nil, err
			}
			ts, err := result.GetInt64(ctx, row, 2)
			if err != nil {
				return nil, err
			}
			level, err := result.GetString(ctx, row, 3)
			if err != nil {
				return nil, err
			}
			rows = append(rows, databranchutils.DataBranchMetadata{
				TableID: id, PTableID: parent, CloneTS: ts,
				LineageOnly: databranchutils.IsAlterLineageLevel(level),
			})
		}
	}
	return databranchutils.NewDAG(rows), nil
}

func executeRestoreClone(ctx context.Context, bh BackgroundExec, targetAccount uint32, database, table string,
	execute func(context.Context) error,
) error {
	state, ok := ctx.Value(restoreBranchHistoryKey{}).(*restoreBranchHistory)
	if !ok || needSkipDb(database) {
		return execute(ctx)
	}
	var receipt compile.RestoreCloneReceipt
	if err := execute(compile.WithRestoreCloneReceipt(ctx, &receipt)); err != nil {
		return err
	}
	if receipt.SourcePhysicalID == 0 || receipt.SourceLogicalID == 0 {
		return moerr.NewInternalError(ctx, "restore branch origin: missing CLONE source identity")
	}
	target, err := readRestoredCloneTarget(ctx, bh, targetAccount, database, table)
	if err != nil {
		return err
	}
	root := state.roots[restoreTableIdentity{receipt.SourcePhysicalID, receipt.SourceLogicalID}]
	state.values = append(state.values, fmt.Sprintf("(%d,%d,%d)", target.logical, root, target.logical))
	if history, ok := state.restitch[receipt.SourcePhysicalID]; ok {
		restitch := &cloneReceipt{srcTableID: receipt.SourcePhysicalID, dstTableID: target.physical}
		if err := publishRestoredBranchLineage(defines.AttachAccountId(ctx, sysAccountID), bh, restitch, history); err != nil {
			return err
		}
	}
	return nil
}

func restoredCloneTargetSQL(account uint32, database, table string) string {
	return fmt.Sprintf("select rel_id,coalesce(nullif(rel_logical_id,0),rel_id) from mo_catalog.mo_tables where account_id=%d and reldatabase=%s and relname=%s",
		account, quoteSQLStringLiteral(database), quoteSQLStringLiteral(table))
}

func readRestoredCloneTarget(ctx context.Context, bh BackgroundExec, account uint32, database, table string) (restoreTableIdentity, error) {
	defer bh.ClearExecResultSet()
	ctx = defines.AttachAccountId(ctx, account)
	results, err := historicalLineageQuery(ctx, bh, restoredCloneTargetSQL(account, database, table))
	if err != nil {
		return restoreTableIdentity{}, err
	}
	if len(results) != 1 || results[0].GetRowCount() != 1 {
		return restoreTableIdentity{}, moerr.NewInternalErrorf(ctx, "restore branch origin: expected one target identity for %s.%s", database, table)
	}
	physical, err := results[0].GetUint64(ctx, 0, 0)
	if err != nil {
		return restoreTableIdentity{}, err
	}
	logical, err := results[0].GetUint64(ctx, 0, 1)
	if err != nil {
		return restoreTableIdentity{}, err
	}
	if physical == 0 || logical == 0 {
		return restoreTableIdentity{}, moerr.NewInternalError(ctx, "restore branch origin: incomplete target identity")
	}
	return restoreTableIdentity{physical, logical}, nil
}

func flushRestoredBranchOrigins(ctx context.Context, bh BackgroundExec) error {
	state, ok := ctx.Value(restoreBranchHistoryKey{}).(*restoreBranchHistory)
	if !ok {
		return nil
	}
	return writeBranchRestoreOrigins(ctx, bh, state.values)
}

const restoredPickHistoryUnavailable = "DATA BRANCH PICK with FAIL or SKIP requires branch history unavailable after restore"

// checkRestoredPickHistory verifies that a bounded PICK can trust the
// destination history. A shared ancestor is usable only if it belongs to the
// same materialized lineage as each restored endpoint.
func checkRestoredPickHistory(ctx context.Context, ses *Session, bh BackgroundExec, dag *databranchutils.DataBranchDAG,
	source, target engine.Relation, lca uint64, lower types.TS, protect bool,
) (sourceBoundary, targetBoundary uint64, err error) {
	sourceID, targetID := source.GetTableIdentity().LogicalID, target.GetTableIdentity().LogicalID
	origins, err := readBranchRestoreOrigins(ctx, bh, types.TS{}, sourceID, targetID)
	if err != nil || (!origins[0].present && !origins[1].present) {
		return 0, 0, err
	}

	snapshot := types.TimestampToTS(ses.GetTxnHandler().GetTxn().SnapshotTS())
	if lca != 0 {
		lcaOrigin, err := readPickLCAOrigin(ctx, bh, dag, source, target, lca, snapshot)
		if err != nil {
			return 0, 0, err
		}
		replayable := lcaOrigin.present && lcaOrigin.boundary != 0
		for _, origin := range origins {
			if origin.present && origin.boundary != lcaOrigin.boundary {
				replayable = false
			}
		}
		if replayable {
			return 0, 0, nil
		}
	}

	if origins[0].present {
		sourceBoundary = origins[0].boundary
		if sourceBoundary == 0 {
			sourceBoundary = sourceID
		}
	}
	if origins[1].present {
		targetBoundary = origins[1].boundary
		if targetBoundary == 0 {
			targetBoundary = targetID
		}
	}
	// ACCEPT explicitly applies this source delta, even when the old
	// destination conflict history cannot be reconstructed.
	if !protect {
		return sourceBoundary, targetBoundary, nil
	}

	roots := [2]uint64{origins[0].root, origins[1].root}
	rels := [2]engine.Relation{source, target}
	for i, rel := range rels {
		if !origins[i].present {
			roots[i], err = pickUnrestoredRoot(ctx, bh, dag, rel, snapshot)
			if err != nil {
				return 0, 0, err
			}
		}
	}
	if roots[0] != 0 && roots[1] != 0 && roots[0] != roots[1] {
		return sourceBoundary, targetBoundary, nil
	}
	for i, other := range rels {
		restored := rels[1-i]
		if !origins[i].present && origins[1-i].present &&
			provePickRootCreatedAfterRestore(ctx, ses, bh, dag, other, restored, lower, snapshot) {
			return sourceBoundary, targetBoundary, nil
		}
	}
	if err = ctx.Err(); err != nil {
		return 0, 0, err
	}
	return 0, 0, moerr.NewNotSupported(ctx, restoredPickHistoryUnavailable)
}

func readPickLCAOrigin(ctx context.Context, bh BackgroundExec, dag *databranchutils.DataBranchDAG,
	source, target engine.Relation, lca uint64, snapshot types.TS,
) (pickRestoreOrigin, error) {
	for _, rel := range []engine.Relation{source, target} {
		if rel.GetTableID(ctx) == lca {
			origins, err := readBranchRestoreOrigins(ctx, bh, types.TS{}, rel.GetTableIdentity().LogicalID)
			if err != nil {
				return pickRestoreOrigin{}, err
			}
			return origins[0], nil
		}
	}
	// A physical LCA can be an ALTER or TRUNCATE replacement of a logical
	// restore boundary. Use the physical generation and the timestamp at
	// which it was a parent, rather than treating its ID as a logical root.
	for _, rel := range []engine.Relation{source, target} {
		path, times, ok := dag.PathFromAncestor(rel.GetTableID(ctx), lca)
		if !ok || len(path) < 2 {
			continue
		}
		for _, at := range []types.TS{snapshot, types.BuildTS(times[1], 0)} {
			logical, err := readPickPhysicalLogicalID(ctx, bh, lca, at)
			if err != nil {
				return pickRestoreOrigin{}, err
			}
			if logical == 0 {
				continue
			}
			origins, err := readBranchRestoreOrigins(ctx, bh, at, logical)
			if err != nil {
				return pickRestoreOrigin{}, err
			}
			if origins[0].present {
				return origins[0], nil
			}
		}
	}
	return pickRestoreOrigin{}, nil
}

func readPickPhysicalLogicalID(ctx context.Context, bh BackgroundExec, physical uint64, at types.TS) (uint64, error) {
	sysCtx := defines.AttachAccountId(ctx, catalog.System_Account)
	defer bh.ClearExecResultSet()
	if at.IsEmpty() {
		return 0, nil
	}
	ids, err := readRestoredForkParents(sysCtx, bh, at, []uint64{physical})
	return ids[physical], err
}

func pickUnrestoredRoot(ctx context.Context, bh BackgroundExec, dag *databranchutils.DataBranchDAG,
	rel engine.Relation, snapshot types.TS,
) (uint64, error) {
	source := restoreTableIdentity{rel.GetTableID(ctx), rel.GetTableIdentity().LogicalID}
	path, times, proven := restoreOriginPath(dag, source)
	if !proven {
		return 0, nil
	}
	for i := 1; i < len(path); i++ {
		if dag.IsLineageOnly(path[i]) {
			continue
		}
		physical := path[i-1]
		for _, at := range []types.TS{snapshot, types.BuildTS(times[i], 0)} {
			logical, err := readPickPhysicalLogicalID(ctx, bh, physical, at)
			if err != nil {
				return 0, err
			}
			if logical == 0 {
				continue
			}
			origins, err := readBranchRestoreOrigins(ctx, bh, at, logical)
			if err != nil {
				return 0, err
			}
			return restoredForkRoot(dag, physical, logical, origins[0]), nil
		}
		return 0, nil
	}
	return source.logical, nil
}

func provePickRootCreatedAfterRestore(ctx context.Context, ses *Session, bh BackgroundExec, dag *databranchutils.DataBranchDAG,
	independent, restored engine.Relation, lower, snapshot types.TS,
) bool {
	physical, logical := independent.GetTableID(ctx), independent.GetTableIdentity().LogicalID
	path, _, ok := dag.PathFromRoot(physical)
	if !ok && dag.Exists(physical) {
		return false
	}
	for i := 1; i < len(path); i++ {
		if !dag.IsLineageOnly(path[i]) {
			return false
		}
	}
	if len(path) > 0 {
		physical = path[0]
	}
	if logical == 0 || (physical != logical && dag.Exists(logical)) {
		return false
	}

	// Resolve the original catalog version even when an un-edged TRUNCATE
	// removed that physical generation or COMMENT rewrote the current row.
	created, original, err := readTableCatalogCommitTS(ctx, ses, logical, snapshot, nil)
	if err != nil || !original {
		if visible, lookupErr := readPickPhysicalLogicalID(ctx, bh, logical, lower); lookupErr == nil && visible == logical {
			created, original, err = readTableCatalogCommitTS(ctx, ses, logical, lower, nil)
		}
		if err != nil || !original {
			def := independent.GetTableDef(ctx)
			bound, boundErr := getDatabaseCreatedTimeLowerBoundByPK(ctx, ses, ses.GetAccountId(),
				independent.GetDBID(ctx), def.GetDbName(), snapshot)
			if boundErr != nil {
				return false
			}
			created, err = getTableCreationCommitTSByCollectChanges(ctx, ses, logical, snapshot, bound, packMoDatabaseCPKey(ses.GetAccountId(), def.GetDbName()), false, true)
		}
	}
	if err != nil || created.IsEmpty() {
		return false
	}

	// An independent root must be proven in the same owner's catalog, after
	// the restored logical table was already visible. Missing historical
	// metadata or a fork edge at the original insert is insufficient.
	defer bh.ClearExecResultSet()
	account := ses.GetAccountId()
	rows, err := historicalLineageQuery(ctx, bh, fmt.Sprintf(
		"select 1 from mo_catalog.mo_tables {MO_TS = '%s'} where account_id=%d and coalesce(nullif(rel_logical_id,0),rel_id)=%d limit 1",
		created.Prev().ToString(), account, restored.GetTableIdentity().LogicalID))
	if err != nil || !execResultArrayHasData(rows) {
		return false
	}
	sysCtx := defines.AttachAccountId(ctx, catalog.System_Account)
	rows, err = historicalLineageQuery(sysCtx, bh, fmt.Sprintf(
		"select 1 from mo_catalog.%s {MO_TS = '%s'} where table_id=%d and p_table_id<>0 limit 1",
		catalog.MO_BRANCH_METADATA, created.ToString(), logical))
	return err == nil && !execResultArrayHasData(rows)
}

func trimPickRestoreBoundary(path []uint64, times []types.TS, lineageOnly []bool, boundary uint64) ([]uint64, []types.TS, []bool) {
	start := slices.Index(path, boundary)
	if start <= 0 {
		return path, times, lineageOnly
	}
	return path[start:], times[start:], lineageOnly[start:]
}
