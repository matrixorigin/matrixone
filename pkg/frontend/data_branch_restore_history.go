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
	"github.com/matrixorigin/matrixone/pkg/sql/plan"
	"github.com/matrixorigin/matrixone/pkg/vm/engine"
)

type restoreBranchHistoryKey struct{}

type restoreBranchHistory struct {
	dag     *databranchutils.DataBranchDAG
	session FeSession
}

func withRestoreBranchHistory(ctx context.Context, bh BackgroundExec, snapshotTS int64) (context.Context, error) {
	defer bh.ClearExecResultSet()
	state := restoreBranchHistory{}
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

// Origins are keyed by logical ID. A present record with root 0 represents a
// restore whose original root could not be identified from retained history.
func readBranchRestoreOrigins(ctx context.Context, bh BackgroundExec, at types.TS, ids ...uint64) ([]pickRestoreOrigin, error) {
	origins := make([]pickRestoreOrigin, len(ids))
	idsSQL := make([]string, len(ids))
	for i, id := range ids {
		idsSQL[i] = strconv.FormatUint(id, 10)
	}
	var snapshot string
	if !at.IsEmpty() {
		snapshot = fmt.Sprintf(" {MO_TS = '%s'}", at.ToString())
	}
	ctx = defines.AttachAccountId(ctx, catalog.System_Account)
	defer bh.ClearExecResultSet()
	results, err := historicalLineageQuery(ctx, bh, fmt.Sprintf(
		"select logical_id,root_logical_id from mo_catalog.%s%s where logical_id in (%s)",
		catalog.MO_BRANCH_ORIGIN, snapshot, strings.Join(idsSQL, ",")))
	if err != nil {
		if !at.IsEmpty() && moerr.IsMoErrCode(err, moerr.ErrNoSuchTable) {
			// A snapshot may predate the origin catalog.
			return origins, nil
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
			for i, wanted := range ids {
				if id == wanted {
					origins[i] = pickRestoreOrigin{root: root, present: true}
				}
			}
		}
	}
	return origins, nil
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

type restoreCloneSourceKey struct{}

func withRestoreCloneSource(ctx context.Context, database string) context.Context {
	_, enabled := ctx.Value(restoreBranchHistoryKey{}).(restoreBranchHistory)
	if !enabled || slices.Contains(catalog.SystemDatabases, database) {
		return ctx
	}
	return context.WithValue(ctx, restoreCloneSourceKey{}, new(restoreTableIdentity))
}

// The restore clone binds the original physical generation before replacing
// the name. Record that source and resolve the new target in the same txn.
func recordRestoredBranchOrigin(ctx context.Context, bh BackgroundExec, snapshotTS int64,
	targetAccount uint32, database, table string,
) error {
	source, enabled := ctx.Value(restoreCloneSourceKey{}).(*restoreTableIdentity)
	if !enabled {
		return nil
	}
	if source.logical == 0 || source.physical == 0 {
		return moerr.NewInternalError(ctx, "restore branch history: missing clone source identity")
	}
	state := ctx.Value(restoreBranchHistoryKey{}).(restoreBranchHistory)
	target, err := readRestoredTargetLogicalID(ctx, bh, targetAccount, database, table)
	if err != nil {
		return err
	}

	if target == 0 {
		return moerr.NewInternalError(ctx, "restore branch history: missing target identity")
	}
	root, err := resolveRestoredBranchOrigin(ctx, bh, state, types.BuildTS(snapshotTS, 0), *source)
	if err != nil && !restoreBranchHistoryUnavailable(err) {
		return err
	}
	// Missing historical objects leave root 0. Persist that marker so
	// bounded PICK cannot mistake this table for an independent root.
	return writeBranchRestoreOrigins(ctx, bh, []string{fmt.Sprintf("(%d,%d)", target, root)})
}

func resolveRestoredBranchOrigin(ctx context.Context, bh BackgroundExec, state restoreBranchHistory,
	snapshot types.TS, source restoreTableIdentity,
) (uint64, error) {
	previous, err := readBranchRestoreOrigins(ctx, bh, snapshot, source.logical)
	if err != nil {
		return 0, err
	}
	if previous[0].present {
		return previous[0].root, nil
	}
	if state.dag == nil {
		return 0, nil
	}
	return restoredBranchRoot(ctx, bh, state, snapshot, source)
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

func restoredBranchRoot(ctx context.Context, bh BackgroundExec, state restoreBranchHistory, snapshot types.TS,
	source restoreTableIdentity,
) (uint64, error) {
	lineageID := source.physical
	if !state.dag.Exists(lineageID) {
		lineageID = source.logical
		if !state.dag.Exists(lineageID) {
			return source.logical, nil
		}
	}
	path, times, ok := state.dag.PathFromRoot(lineageID)
	if !ok {
		// The source has lineage, but we cannot prove its root.
		return 0, nil
	}
	for i := 1; i < len(path); i++ {
		if state.dag.IsLineageOnly(path[i]) {
			continue
		}
		logical, at, err := readBranchForkParentLogicalID(
			ctx, state.session, bh, path[i-1], path[i], snapshot, types.BuildTS(times[i], 0))
		if err != nil || logical == 0 {
			return 0, err
		}
		mapped, err := readBranchRestoreOrigins(ctx, bh, at, logical)
		if err != nil {
			return 0, err
		}
		if mapped[0].present {
			return mapped[0].root, nil
		}
		return logical, nil
	}
	return source.logical, nil
}

func readBranchForkParentLogicalID(ctx context.Context, ses FeSession, bh BackgroundExec,
	parentID, childID uint64, snapshot, forkSnapshot types.TS,
) (uint64, types.TS, error) {
	ctx = defines.AttachAccountId(ctx, catalog.System_Account)
	defer bh.ClearExecResultSet()
	var logical uint64
	at, err := lookupPickForkParent(ctx, ses, childID, snapshot, forkSnapshot,
		func(at types.TS) (bool, error) {
			query := fmt.Sprintf("select coalesce(nullif(rel_logical_id,0),rel_id) from mo_catalog.mo_tables {MO_TS = '%s'} where rel_id = %d", at.ToString(), parentID)
			rows, err := getStringColsList(ctx, bh, query, 0)
			if err != nil || len(rows) == 0 {
				return false, err
			}
			logical, err = parseCatalogID(rows[0], 1)
			return logical != 0, err
		})
	return logical, at, err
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
	if err := ctx.Err(); err != nil {
		return err
	}
	if srcID == 0 || dstID == 0 || srcID == dstID {
		return moerr.NewNotSupported(ctx, "DATA BRANCH PICK with FAIL or SKIP requires branch history unavailable after restore")
	}
	return nil
}

func pickLogicalRoot(ctx context.Context, ses *Session, bh BackgroundExec, dag *databranchutils.DataBranchDAG, side pickRestoreSide) uint64 {
	for i := 1; i < len(side.path); i++ {
		if dag.IsLineageOnly(side.path[i]) {
			continue
		}
		snapshot := types.TimestampToTS(ses.GetTxnHandler().GetTxn().SnapshotTS())
		logical, _, err := readBranchForkParentLogicalID(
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
