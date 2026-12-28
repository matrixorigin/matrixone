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
	"fmt"
	"strings"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/defines"
	"github.com/matrixorigin/matrixone/pkg/objectio"
	"github.com/matrixorigin/matrixone/pkg/pb/api"
	"github.com/matrixorigin/matrixone/pkg/pb/lock"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	plan2 "github.com/matrixorigin/matrixone/pkg/sql/plan"
	"github.com/matrixorigin/matrixone/pkg/util/executor"
	"github.com/matrixorigin/matrixone/pkg/util/fault"
)

func (c *Compile) alterTableInstantAdd(qry *plan.AlterTable) error {
	ctx := c.proc.Ctx
	op := c.proc.GetTxnOperator()
	if !plan2.InstantAddTxnAllowed(ctx, op) {
		return c.rejectInstantAdd("instant ADD COLUMN requires an autocommit pessimistic RC transaction")
	}
	fault.TriggerFaultWithContext(ctx, "instant-add-after-plan:"+qry.TableDef.Name)

	// Strict Lock Order I2: D-S -> T-X (group = accountID) -> physical table lock -> A-X (group = 0) -> TN barrier.
	// Never acquire R / D / T / physical locks after A-X is held.
	db, name := qry.Database, qry.TableDef.Name
	if err := lockMoDatabase(c, db, lock.LockMode_Shared); err != nil {
		return err
	}
	if err := lockMoTable(c, db, name, lock.LockMode_Exclusive); err != nil {
		return err
	}
	dbSource, err := c.e.Database(ctx, db, op)
	if err != nil {
		return err
	}
	rel, err := dbSource.Relation(ctx, name, nil)
	if err != nil {
		return err
	}
	if err = lockTableForSnapshotRefresh(ctx, c.e, c.proc, rel, db, true); err != nil {
		return err
	}

	// Re-check relation identity/version BEFORE acquiring global A-X:
	// T-X already excludes concurrent table DDLs, so any version drift seen
	// here can safely trigger statement retry on explicit ALGORITHM=INSTANT
	// without ever holding A-X across a retry.
	rel, err = dbSource.Relation(ctx, name, nil)
	if err != nil {
		return err
	}
	live := rel.GetTableDef(ctx)
	extra := rel.GetExtraInfo()
	if live.GetTblId() != qry.TableDef.TblId || live.GetVersion() != qry.TableDef.Version || extra == nil {
		if c.isExplicitInstantAlgorithm() {
			return moerr.NewTxnNeedRetryWithDefChanged(ctx)
		}
		return c.rejectInstantAdd("table definition changed concurrently")
	}

	fault.TriggerFaultWithContext(ctx, "instant-add-before-admission-lock:"+qry.TableDef.Name)
	// Disable Compile.Run statement retries BEFORE attempting global A-X so
	// even a failure inside lockSchemaEvolutionAdmission after taking A-X
	// (e.g. during TN read barrier or snapshot advance) can never retry or
	// rebuild COPY while holding A-X (upholding I2 lock order and I4).
	c.disableRetry = true
	if err = lockSchemaEvolutionAdmission(ctx, c.e, c.proc, lock.LockMode_Exclusive); err != nil {
		return err
	}
	fault.TriggerFaultWithContext(ctx, "instant-add-after-admission-lock:"+qry.TableDef.Name)

	// From this point on A-X is held until transaction end. Never return
	// ErrTxnNeedRetryWithDefChanged (which would retry in-txn under A-X and
	// violate I2/I4); always route disqualifications through rejectInstantAdd.
	rel, err = dbSource.Relation(ctx, name, nil)
	if err != nil {
		return err
	}
	live = rel.GetTableDef(ctx)
	extra = rel.GetExtraInfo()
	if live.GetTblId() != qry.TableDef.TblId || live.GetVersion() != qry.TableDef.Version || extra == nil {
		return c.rejectInstantAdd("table definition changed concurrently")
	}
	if extra.FromPublication {
		return c.rejectInstantAdd("table is a publication subscriber")
	}
	account, err := defines.GetAccountId(ctx)
	if err != nil {
		return err
	}

	// Authoritative kill-switch check linearized by A-X + TN read barrier.
	enabled, err := c.readInstantAddVariable(account)
	if err != nil {
		return err
	}
	if !enabled {
		return c.rejectInstantAdd(plan2.InstantAddDisabled)
	}

	// Authoritative consumer coverage check (publications, published views,
	// query publications, and CDC tasks) under A-X + TN read barrier.
	target := SchemaEvolutionTarget{
		AccountID:  account,
		DatabaseID: live.DbId,
		Database:   db,
		Table:      name,
		LogicalID:  plan2.SnapshotTableID(live),
		PhysicalID: live.TblId,
	}
	covered, reason, err := InstantAddSourceCovered(ctx, c, target)
	if err != nil {
		return err
	}
	if covered {
		if reason == "" {
			reason = "table is covered by CDC or a publication"
		}
		return c.rejectInstantAdd(reason)
	}
	if extra.NextColSeqnum == 0 || extra.NextColSeqnum >= objectio.SEQNUM_UPPER {
		return c.rejectInstantAdd("column sequence space is exhausted")
	}

	replace := plan2.DeepCopyTableDef(qry.CopyTableDef, true)
	add := qry.Actions[0].GetAddColumn()
	pos := int(add.Pos)
	if pos < 0 || pos >= len(replace.GetCols()) || replace.Cols[pos].Name != add.Name {
		return moerr.NewInternalError(ctx, "instant ADD COLUMN has no replacement column")
	}
	replace.Cols[pos].Seqnum = extra.NextColSeqnum
	ownership, err := c.loadRelationCatalogOwnership(account, live.TblId, live.TableType)
	if err != nil {
		return err
	}
	return rel.AlterTable(ctx, nil, []*api.AlterTableReq{
		api.NewGuardedReplaceDefReq(live.DbId, live.TblId, live.Version,
			ownership.creator, ownership.owner, int64(ownership.createdTime), replace),
		api.NewAddColumnDefReq(live.DbId, live.TblId, replace.Cols[pos], add.Pos),
	})
}

func (c *Compile) isExplicitInstantAlgorithm() bool {
	stmt, ok := c.stmt.(*tree.AlterTable)
	if !ok {
		return true
	}
	return plan2.IsExplicitInstantAddCandidate(stmt)
}

func (c *Compile) rejectInstantAdd(reason string) error {
	if c.isExplicitInstantAlgorithm() {
		return plan2.InstantAddUnsupported(c.proc.Ctx, reason)
	}
	// Implicit Instant ADD must roll back T1 completely (releasing D-S, T-X,
	// physical lock, and global A-X) before frontend restarts a clean COPY T2.
	return plan2.NewInstantAddCopyFallback(reason)
}

func (c *Compile) readInstantAddVariable(account uint32) (bool, error) {
	result, err := c.runSqlWithResultAndOptions(fmt.Sprintf(
		"select variable_value from mo_catalog.mo_mysql_compatibility_mode where account_id = %d and system_variables = true and variable_name = 'enable_instant_add_column'",
		account), int32(catalog.System_Account), executor.StatementOption{}.WithDisableLog())
	if err != nil {
		return false, err
	}
	defer result.Close()
	found, enabled := 0, false
	result.ReadRows(func(rows int, cols []*vector.Vector) bool {
		if rows != 0 {
			found += rows
			val := strings.TrimSpace(cols[0].GetStringAt(0))
			enabled = val == "1" || strings.EqualFold(val, "on") || strings.EqualFold(val, "true")
		}
		return true
	})
	if found > 1 {
		return false, moerr.NewInternalError(c.proc.Ctx, "duplicate enable_instant_add_column catalog rows")
	}
	return enabled, nil
}
