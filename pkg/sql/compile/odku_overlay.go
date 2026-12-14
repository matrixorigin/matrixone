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

package compile

import (
	"slices"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	lockpb "github.com/matrixorigin/matrixone/pkg/pb/lock"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/lockop"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/odkuoverlay"
	plan2 "github.com/matrixorigin/matrixone/pkg/sql/plan"
)

type odkuOverlayLockTarget struct {
	tableID         uint64
	pkType          plan.Type
	expectedVersion uint32
}

func (c *Compile) registerOdkuOverlayTargets(ctx *plan.OdkuOverlayCtx) {
	if ctx == nil {
		return
	}
	if ctx.BaseObjRef != nil {
		c.appendMetaTables(ctx.BaseObjRef)
	}
	add := func(tableID uint64, pkType plan.Type, expectedVersion uint32) {
		if tableID == 0 {
			return
		}
		for _, existing := range c.odkuOverlayLockTargets {
			if existing.tableID == tableID {
				return
			}
		}
		c.odkuOverlayLockTargets = append(c.odkuOverlayLockTargets, odkuOverlayLockTarget{
			tableID:         tableID,
			pkType:          pkType,
			expectedVersion: expectedVersion,
		})
	}
	if ctx.BaseTableDef != nil {
		add(ctx.BaseTableDef.TblId, ctx.BasePhysicalPkType, ctx.ExpectedBaseTableVersion)
	}
	for _, u := range ctx.UniqueIndexes {
		if u == nil {
			continue
		}
		if u.ObjRef != nil {
			c.appendMetaTables(u.ObjRef)
		}
		if u.TableDef != nil {
			add(u.TableDef.TblId, u.PhysicalPkType, u.ExpectedTableVersion)
		}
	}
}

// lockOdkuOverlayTables acquires exclusive table locks on the target base table
// and every maintained secondary UNIQUE index table BEFORE any source or overlay
// reader opens. On RC it additionally acquires the authoritative TN logtail read
// barrier and advances the snapshot so cold-started lock tables cannot hide
// prior commits, then verifies physical catalog versions for both RC and SI.
func (c *Compile) lockOdkuOverlayTables() error {
	if len(c.odkuOverlayLockTargets) == 0 || c.proc == nil || c.e == nil {
		return nil
	}
	txnOp := c.proc.GetTxnOperator()
	if txnOp == nil || !txnOp.Txn().IsPessimistic() {
		return nil
	}

	targets := slices.Clone(c.odkuOverlayLockTargets)
	slices.SortFunc(targets, func(a, b odkuOverlayLockTarget) int {
		if a.tableID < b.tableID {
			return -1
		}
		if a.tableID > b.tableID {
			return 1
		}
		return 0
	})

	ctx := c.proc.Ctx
	for _, target := range targets {
		pkTyp := plan2.MakeTypeByPlan2Type(target.pkType)
		if !lockop.SupportsTotalLockTableRange(pkTyp) {
			return moerr.NewNotSupported(ctx, "ON DUPLICATE KEY UPDATE modifying secondary unique key on unsupported key type")
		}
		if err := lockop.LockTableForSnapshotRefreshWithContext(
			ctx,
			c.e,
			c.proc,
			target.tableID,
			pkTyp,
			lockpb.LockMode_Exclusive,
			false,
		); err != nil {
			return err
		}
	}

	if txnOp.Txn().IsRCIsolation() {
		if barrier, ok := getLogtailReadBarrier(c.e); ok {
			frontier, err := barrier.AcquireLogtailReadBarrier(ctx)
			if err != nil {
				return err
			}
			if !txnOp.Txn().SnapshotTS.Greater(frontier) {
				if err := txnOp.UpdateSnapshot(ctx, frontier.Next()); err != nil {
					return err
				}
			}
		}
	}

	// Verify physical catalog versions under the held exclusive table locks so a
	// cold-started lock table cannot hide a concurrent DDL committed before lock acquisition.
	for _, target := range targets {
		_, _, rel, err := c.e.GetRelationById(ctx, txnOp, target.tableID)
		defChanged := false
		if err != nil {
			if !moerr.IsMoErrCode(err, moerr.ErrNoSuchTable) {
				return err
			}
			defChanged = true
		} else if rel != nil {
			if def := rel.GetTableDef(ctx); def != nil && def.Version != target.expectedVersion {
				defChanged = true
			}
		}
		if defChanged {
			if txnOp.Txn().IsRCIsolation() {
				return moerr.NewTxnNeedRetryWithDefChangedNoCtx()
			}
			return moerr.NewTxnWWConflict(ctx, target.tableID, "table definition changed")
		}
	}
	return nil
}

func (c *Compile) compileOdkuOverlay(node *plan.Node, ss []*Scope) ([]*Scope, error) {
	if node.OdkuOverlayCtx == nil {
		return nil, moerr.NewInternalError(c.proc.Ctx, "ODKU_OVERLAY node missing context")
	}
	node.NotCacheable = true
	c.registerOdkuOverlayTargets(node.OdkuOverlayCtx)

	currentFirstFlag := c.anal.isFirst
	if len(ss) > 1 || (len(ss) == 1 && (ss[0].NodeInfo.Mcpu > 1 || !c.scopesRunOnCoordinator(ss))) {
		ss = []*Scope{c.newMergeScope(ss)}
	}
	for i := range ss {
		op := odkuoverlay.NewArgument()
		op.Ctx = node.OdkuOverlayCtx
		op.Engine = c.e
		op.TxnOffset = c.TxnOffset
		op.SetAnalyzeControl(c.anal.curNodeIdx, currentFirstFlag)
		ss[i].setRootOperator(op)
	}
	c.anal.isFirst = false
	return ss, nil
}
