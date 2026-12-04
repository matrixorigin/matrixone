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
	"strings"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/defines"
	"github.com/matrixorigin/matrixone/pkg/frontend/databranchutils"
)

type restoreBranchHistoryKey struct{}

type restoreBranchHistory struct {
	snapshotTS int64
	historical restoreBranchRoots
	current    restoreBranchRoots
	markers    []string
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
	return context.WithValue(ctx, restoreBranchHistoryKey{}, &restoreBranchHistory{
		snapshotTS: snapshotTS, historical: historical, current: current,
	}), nil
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
		if !databranchutils.IsLiveBranchLevel(row.Level) && !databranchutils.IsRestoreLineageLevel(row.Level) {
			continue
		}
		if path, _, ok := dag.PathFromRoot(row.TableID); ok {
			roots[path[0]] = struct{}{}
		}
	}
	return restoreBranchRoots{dag: dag, roots: roots}, nil
}

func (r restoreBranchRoots) root(physical, logical uint64) uint64 {
	if len(r.roots) == 0 {
		return 0
	}
	for _, id := range [...]uint64{physical, logical} {
		path, _, ok := r.dag.PathFromRoot(id)
		if ok {
			if _, affected := r.roots[path[0]]; affected {
				return path[0]
			}
		}
	}
	return 0
}

// recordRestoredBranchHistory associates the recreated generation with the
// source component's original root. It never joins the two generations in the
// execution DAG: a recorded origin is evidence of lost history, not a usable
// clone snapshot. Ordinary clones do not go through this restore-only path.
func recordRestoredBranchHistory(ctx context.Context, bh BackgroundExec, source, dest uint32, database, table string) error {
	state, _ := ctx.Value(restoreBranchHistoryKey{}).(*restoreBranchHistory)
	if state == nil || len(state.historical.roots)+len(state.current.roots) == 0 ||
		slices.Contains(catalog.SystemDatabases, database) {
		return nil
	}
	sysCtx := defines.AttachAccountId(ctx, catalog.System_Account)
	defer bh.ClearExecResultSet()
	predicate := fmt.Sprintf(" and reldatabase = %s and relname = %s",
		quoteSQLStringLiteral(database), quoteSQLStringLiteral(table))
	historical := fmt.Sprintf(" {MO_TS = %d}", state.snapshotTS)
	physical, logical, err := readRestoreTableIdentity(sysCtx, bh, historical,
		fmt.Sprintf("account_id = %d", source)+predicate)
	if err != nil || physical == 0 {
		return err
	}

	root := state.historical.root(physical, logical)
	graph := state.historical.dag
	at := historical
	if root == 0 {
		// A sibling may have forked from the source generation between the
		// requested snapshot and the restore. Preserve that evidence too.
		root = state.current.root(physical, logical)
		graph = state.current.dag
		at = ""
	}
	if root == 0 {
		return nil
	}
	origin, restored := graph.RestoreOrigin(root)
	if !restored {
		if root == physical {
			origin = logical
		} else {
			_, origin, err = readRestoreTableIdentity(sysCtx, bh, at, fmt.Sprintf("rel_id = %d", root))
			if err != nil {
				return err
			}
			if origin == 0 {
				// A replaced or dropped root may only be visible at the
				// first retained logical fork of this source.
				path, stamps, ok := graph.PathFromRoot(physical)
				if ok {
					for i := 1; i < len(path); i++ {
						if graph.IsLineageOnly(path[i]) || stamps[i] <= 0 {
							continue
						}
						_, origin, err = readRestoreTableIdentity(sysCtx, bh,
							fmt.Sprintf(" {MO_TS = %d}", stamps[i]), fmt.Sprintf("rel_id = %d", path[i-1]))
						if err != nil {
							return err
						}
						break
					}
				}
			}
		}
	}

	destination, _, err := readRestoreTableIdentity(sysCtx, bh, "", fmt.Sprintf("account_id = %d", dest)+predicate)
	if err != nil {
		return err
	}
	if destination == 0 {
		return moerr.NewNoSuchTable(ctx, database, table)
	}
	state.markers = append(state.markers, fmt.Sprintf("(%d,%d,0,%d,'%s',false)",
		destination, state.snapshotTS, dest, databranchutils.RestoreLineageLevel(origin)))
	return nil
}

func readRestoreTableIdentity(ctx context.Context, bh BackgroundExec, at, predicate string) (uint64, uint64, error) {
	results, err := historicalLineageQuery(ctx, bh,
		"select rel_id,coalesce(nullif(rel_logical_id,0),rel_id) from mo_catalog.mo_tables"+at+" where "+predicate)
	if err != nil {
		return 0, 0, err
	}
	var physical, logical uint64
	for _, result := range results {
		for row := uint64(0); row < result.GetRowCount(); row++ {
			if physical != 0 {
				return 0, 0, moerr.NewInternalError(ctx, "restore branch history: duplicate table identity")
			}
			if physical, err = result.GetUint64(ctx, row, 0); err != nil {
				return 0, 0, err
			}
			if logical, err = result.GetUint64(ctx, row, 1); err != nil {
				return 0, 0, err
			}
		}
	}
	return physical, logical, nil
}

// Publish just before commit, after any cluster-wide branch catalog replacement.
func publishRestoredBranchHistory(ctx context.Context, bh BackgroundExec) error {
	state, _ := ctx.Value(restoreBranchHistoryKey{}).(*restoreBranchHistory)
	if state == nil {
		return nil
	}
	sysCtx := defines.AttachAccountId(ctx, catalog.System_Account)
	defer bh.ClearExecResultSet()
	for batch := range slices.Chunk(state.markers, dataBranchMetadataIDBatchSize) {
		bh.ClearExecResultSet()
		if err := bh.Exec(sysCtx, "insert into mo_catalog.mo_branch_metadata "+
			"(table_id,clone_ts,p_table_id,creator,level,table_deleted) values "+strings.Join(batch, ",")); err != nil {
			return err
		}
	}
	return nil
}

func checkRestoredPickHistory(ctx context.Context, ses *Session, bh BackgroundExec, dag *databranchutils.DataBranchDAG,
	source, target pickRestoreSide, sourceOrigin, targetOrigin uint64, sourceRestored, targetRestored bool,
) error {
	if !sourceRestored {
		sourceOrigin = committedPickRoot(ctx, ses, bh, dag, source)
	}
	if !targetRestored {
		targetOrigin = committedPickRoot(ctx, ses, bh, dag, target)
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if sourceOrigin == 0 || targetOrigin == 0 || sourceOrigin == targetOrigin {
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
