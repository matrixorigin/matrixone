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

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/features"
	"github.com/matrixorigin/matrixone/pkg/vm/engine"
)

type dataBranchWorkspaceWriteView interface {
	HasUncommittedTableWrites(accountID uint32, databaseID uint64, tableIDs ...uint64) bool
}

type dataBranchPhysicalWriteTables interface {
	GetPhysicalWriteTableIDs(context.Context) ([]uint64, error)
}

func dataBranchPhysicalWriteTableIDs(ctx context.Context, rel engine.Relation) ([]uint64, error) {
	if rel == nil {
		return nil, moerr.NewInternalError(ctx, "cannot establish DATA BRANCH physical write table membership: missing relation")
	}
	var ids []uint64
	if physical, ok := rel.(dataBranchPhysicalWriteTables); ok {
		var err error
		ids, err = physical.GetPhysicalWriteTableIDs(ctx)
		if err != nil {
			return nil, err
		}
	} else {
		// A wrapper may not expose the engine-owned member resolver. A
		// singleton is safe only when its schema identifies a plain table.
		def := rel.GetTableDef(ctx)
		if def == nil || def.Partition != nil || features.IsPartitioned(def.FeatureFlag) {
			return nil, moerr.NewNotSupported(ctx, "DATA BRANCH cannot verify current partitioned table membership")
		}
		ids = []uint64{rel.GetTableID(ctx)}
	}
	if len(ids) == 0 {
		return nil, moerr.NewInternalError(ctx, "cannot establish DATA BRANCH physical write table membership: no tables")
	}
	for _, id := range ids {
		if id == 0 {
			return nil, moerr.NewInternalError(ctx, "cannot establish DATA BRANCH physical write table membership: missing table identity")
		}
	}
	return ids, nil
}

// CollectChanges operates on persisted/committed change history, not the
// caller's active workspace. An explicit historical operand intentionally
// observes its pinned snapshot. For a current operand with pending writes,
// fail explicitly before producing a stale DIFF or applying MERGE/PICK.
func rejectDataBranchUncommittedOperandWrites(ctx context.Context, ses *Session, tables tableStuff) error {
	if !ses.GetTxnHandler().InMultiStmtTransactionMode() {
		return nil
	}
	op := ses.GetTxnHandler().GetTxn()
	if op == nil {
		return nil
	}
	ws := op.GetWorkspace()
	if ws == nil || ws.Readonly() {
		return nil
	}
	checker, canCheck := ws.(dataBranchWorkspaceWriteView)
	tarIdent, baseIdent := tables.endpointIdentities(ctx, ses)
	for _, item := range []struct {
		rel      engine.Relation
		snapshot *plan.Snapshot
		ident    branchIdentity
	}{
		{tables.tarRel, tables.tarSnap, tarIdent},
		{tables.baseRel, tables.baseSnap, baseIdent},
	} {
		if item.snapshot != nil && item.snapshot.TS != nil {
			continue
		}
		// Match the resolved physical owner, not the login account. A
		// transaction may have writes under multiple authorized accounts.
		if !canCheck {
			return moerr.NewNotSupported(ctx, "DATA BRANCH cannot verify current-table writes in this transaction workspace")
		}
		rctx := identityCtx(ctx, item.ident)
		ids, err := dataBranchPhysicalWriteTableIDs(rctx, item.rel)
		if err != nil {
			return err
		}
		if checker.HasUncommittedTableWrites(item.ident.account, item.rel.GetDBID(rctx), ids...) {
			return moerr.NewNotSupported(ctx, "DATA BRANCH on a current table with uncommitted writes; commit or roll back the transaction first")
		}
	}
	return nil
}
