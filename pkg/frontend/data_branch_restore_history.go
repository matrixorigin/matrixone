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

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/defines"
	"github.com/matrixorigin/matrixone/pkg/frontend/databranchutils"
	"github.com/matrixorigin/matrixone/pkg/pb/api"
)

type restoreBranchHistoryKey struct{}

type restoreBranchHistory struct {
	snapshotTS int64
	currentTS  types.TS
	historical restoreBranchRoots
	current    restoreBranchRoots
	session    FeSession
}

type restoreBranchRoots struct {
	dag   *databranchutils.DataBranchDAG
	roots map[uint64]struct{}
}

func withRestoreBranchHistory(ctx context.Context, bh BackgroundExec, snapshotTS int64) (context.Context, error) {
	sysCtx := defines.AttachAccountId(ctx, catalog.System_Account)
	defer bh.ClearExecResultSet()
	historical, err := loadRestoreBranchRoots(sysCtx, bh, fmt.Sprintf(" {MO_TS = %d}", snapshotTS))
	if err != nil && !moerr.IsMoErrCode(err, moerr.ErrNoSuchTable) {
		return ctx, err
	}
	current, err := loadRestoreBranchRoots(sysCtx, bh, "")
	if err != nil {
		return ctx, err
	}

	state := &restoreBranchHistory{snapshotTS: snapshotTS, historical: historical, current: current}
	if back, ok := bh.(*backExec); ok && back.getTxn() != nil {
		state.session = back.backSes
		state.currentTS = types.TimestampToTS(back.getTxn().SnapshotTS())
	}
	return context.WithValue(ctx, restoreBranchHistoryKey{}, state), nil
}

func loadRestoreBranchRoots(ctx context.Context, bh BackgroundExec, at string) (restoreBranchRoots, error) {
	results, err := historicalLineageQuery(ctx, bh,
		"select table_id,p_table_id,level,clone_ts from mo_catalog.mo_branch_metadata"+at)
	if err != nil {
		return restoreBranchRoots{}, err
	}
	var rows []databranchutils.DataBranchMetadata
	for _, result := range results {
		for row := uint64(0); row < result.GetRowCount(); row++ {
			id, err := result.GetUint64(ctx, row, 0)
			if err != nil {
				return restoreBranchRoots{}, err
			}
			parent, err := result.GetUint64(ctx, row, 1)
			if err != nil {
				return restoreBranchRoots{}, err
			}
			level, err := result.GetString(ctx, row, 2)
			if err != nil {
				return restoreBranchRoots{}, err
			}
			cloneTS, err := result.GetInt64(ctx, row, 3)
			if err != nil {
				return restoreBranchRoots{}, err
			}
			rows = append(rows, databranchutils.DataBranchMetadata{
				TableID: id, PTableID: parent, Level: level, CloneTS: cloneTS,
				LineageOnly: databranchutils.IsRebuildLineageLevel(level),
			})
		}
	}
	dag := databranchutils.NewDAG(rows)
	roots := make(map[uint64]struct{})
	for _, row := range rows {
		if !databranchutils.IsLiveBranchLevel(row.Level) {
			continue
		}
		if path, _, ok := dag.PathFromRoot(row.TableID); ok {
			roots[path[0]] = struct{}{}
		}
	}
	return restoreBranchRoots{dag: dag, roots: roots}, nil
}

func (r restoreBranchRoots) path(physical, logical uint64) ([]uint64, []int64) {
	if len(r.roots) == 0 {
		return nil, nil
	}
	for _, id := range [...]uint64{physical, logical} {
		path, times, ok := r.dag.PathFromRoot(id)
		if ok {
			if _, affected := r.roots[path[0]]; affected {
				return path, times
			}
		}
	}
	return nil, nil
}

// restoreTableBranchOrigin binds provenance only to this table's historical
// clone. It takes no ownership of branch edges or the source's retained data.
func restoreTableBranchOrigin(ctx context.Context, bh BackgroundExec, account uint32, database, table string) (context.Context, error) {
	state, _ := ctx.Value(restoreBranchHistoryKey{}).(*restoreBranchHistory)
	if state == nil || slices.Contains(catalog.SystemDatabases, database) {
		return ctx, nil
	}
	sysCtx := defines.AttachAccountId(ctx, catalog.System_Account)
	defer bh.ClearExecResultSet()

	snapshot := types.BuildTS(state.snapshotTS, 0)
	source, err := readRestoreTableIdentity(sysCtx, bh, snapshot, fmt.Sprintf(
		"account_id = %d and reldatabase = %s and relname = %s",
		account, quoteSQLStringLiteral(database), quoteSQLStringLiteral(table)))
	if err != nil || source.physical == 0 {
		return ctx, err
	}
	if source.origin != nil {
		return withRestoredBranchOrigin(ctx, source.origin.LogicalRootId), nil
	}

	graph, at := state.historical, snapshot
	path, times := graph.path(source.physical, source.logical)
	if len(path) == 0 {
		// A surviving sibling can have forked after the requested snapshot.
		graph, at = state.current, state.currentTS
		path, times = graph.path(source.physical, source.logical)
		if len(path) == 0 {
			return ctx, nil
		}
	}

	for i := 1; i < len(path); i++ {
		if graph.dag.IsLineageOnly(path[i]) {
			continue
		}
		var root restoreTableIdentity
		_, err = lookupPickForkParent(sysCtx, state.session, path[i], at, types.BuildTS(times[i], 0),
			func(at types.TS) (bool, error) {
				root, err = readRestoreTableIdentity(sysCtx, bh, at, fmt.Sprintf("rel_id = %d", path[i-1]))
				return root.physical != 0, err
			})
		if err != nil {
			return ctx, err
		}
		if root.origin != nil {
			root.logical = root.origin.LogicalRootId
		}
		return withRestoredBranchOrigin(ctx, root.logical), nil
	}
	return withRestoredBranchOrigin(ctx, source.logical), nil
}

func withRestoredBranchOrigin(ctx context.Context, root uint64) context.Context {
	return context.WithValue(ctx, defines.TableBranchOriginKey{},
		defines.TableBranchOrigin{Restored: true, LogicalRootID: root})
}

type restoreTableIdentity struct {
	physical uint64
	logical  uint64
	origin   *api.BranchRestoreOrigin
}

func readRestoreTableIdentity(ctx context.Context, bh BackgroundExec, at types.TS, predicate string) (restoreTableIdentity, error) {
	results, err := historicalLineageQuery(ctx, bh, fmt.Sprintf(
		"select rel_id,coalesce(nullif(rel_logical_id,0),rel_id),extra_info from mo_catalog.mo_tables {MO_TS = '%s'} where %s",
		at.ToString(), predicate))
	var table restoreTableIdentity
	if err != nil {
		return table, err
	}
	for _, result := range results {
		for row := uint64(0); row < result.GetRowCount(); row++ {
			if table.physical != 0 {
				return restoreTableIdentity{}, moerr.NewInternalError(ctx, "restore branch history: duplicate table identity")
			}
			if table.physical, err = result.GetUint64(ctx, row, 0); err != nil {
				return table, err
			}
			if table.logical, err = result.GetUint64(ctx, row, 1); err != nil {
				return table, err
			}
			isNull, err := result.ColumnIsNull(ctx, row, 2)
			if err != nil {
				return table, err
			}
			if isNull {
				continue
			}
			raw, err := result.GetString(ctx, row, 2)
			if err != nil {
				return table, err
			}
			var extra api.SchemaExtra
			if err = extra.Unmarshal([]byte(raw)); err != nil {
				return table, err
			}
			table.origin = extra.BranchRestoreOrigin
		}
	}
	return table, nil
}

func checkRestoredPickHistory(ctx context.Context, ses *Session, bh BackgroundExec, dag *databranchutils.DataBranchDAG,
	source, target pickRestoreSide, sourceOrigin, targetOrigin *api.BranchRestoreOrigin,
) error {
	srcID, dstID := sourceOrigin.GetLogicalRootId(), targetOrigin.GetLogicalRootId()
	if sourceOrigin == nil {
		srcID = committedPickRoot(ctx, ses, bh, dag, source)
	}
	if targetOrigin == nil {
		dstID = committedPickRoot(ctx, ses, bh, dag, target)
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if srcID == 0 || dstID == 0 || srcID == dstID {
		return moerr.NewNotSupported(ctx, "DATA BRANCH PICK with FAIL or SKIP requires branch history unavailable after restore")
	}
	return nil
}

func committedPickRoot(ctx context.Context, ses *Session, bh BackgroundExec, dag *databranchutils.DataBranchDAG, side pickRestoreSide) uint64 {
	snapshot := types.TimestampToTS(ses.GetTxnHandler().GetTxn().SnapshotTS())
	root, owner, at, err := pickRestoreLineageRoot(ctx, ses, bh, dag, side, snapshot)
	if err != nil || root == nil {
		return 0
	}
	rootCtx := identityCtx(ctx, owner)
	id := root.GetTableDef(rootCtx).GetLogicalId()
	if id == 0 {
		return 0
	}
	created, err := readOriginalTableCatalogCommitTS(rootCtx, ses, owner, root, id, at)
	if err != nil || created.IsEmpty() {
		return 0
	}
	return id
}
