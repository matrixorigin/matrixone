// Copyright 2021 Matrix Origin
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
	"context"
	"fmt"
	"regexp"
	"slices"
	"strings"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/cdc"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/pubsub"
	moruntime "github.com/matrixorigin/matrixone/pkg/common/runtime"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/defines"
	"github.com/matrixorigin/matrixone/pkg/objectio"
	"github.com/matrixorigin/matrixone/pkg/pb/api"
	"github.com/matrixorigin/matrixone/pkg/pb/lock"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/features"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	plan2 "github.com/matrixorigin/matrixone/pkg/sql/plan"
	"github.com/matrixorigin/matrixone/pkg/taskservice"
	"github.com/matrixorigin/matrixone/pkg/util/executor"
	"github.com/matrixorigin/matrixone/pkg/util/fault"
	"github.com/matrixorigin/matrixone/pkg/vm/engine"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
)

func (c *Compile) alterTableInstantAdd(qry *plan.AlterTable) error {
	ctx := c.proc.Ctx
	op := c.proc.GetTxnOperator()
	if !plan2.InstantAddTxnAllowed(ctx, op) {
		return c.rejectInstantAdd("instant ADD COLUMN requires an autocommit pessimistic RC transaction")
	}
	fault.TriggerFaultWithContext(ctx, "instant-add-after-plan:"+qry.TableDef.Name)
	// Publication replay already owns SNAPSHOT and View admission before taking
	// database locks. Use that same order for every schema/coverage writer.
	if err := catalog.LockViewMetadataLifecycle(c.runSqlWithSystemTenant); err != nil {
		return err
	}
	fault.TriggerFaultWithContext(ctx, "instant-add-after-lifecycle-lock:"+qry.TableDef.Name)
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
	// The TN-ordered frontier covers commits from every CN, including SET
	// GLOBAL on connections whose cached system variables are independent.
	if err = c.advanceLifecycleAdmissionSnapshot(); err != nil {
		return err
	}
	rel, err = dbSource.Relation(ctx, name, nil)
	if err != nil {
		return err
	}
	live := rel.GetTableDef(ctx)
	extra := rel.GetExtraInfo()
	if live.GetTblId() != qry.TableDef.TblId || live.GetVersion() != qry.TableDef.Version || extra == nil {
		return moerr.NewTxnNeedRetryWithDefChanged(ctx)
	}
	if extra.FromPublication {
		return c.rejectInstantAdd("table is a publication subscriber")
	}
	account, err := defines.GetAccountId(ctx)
	if err != nil {
		return err
	}
	covered, err := InstantAddSourceCovered(ctx, c.proc, account, live)
	if err != nil {
		return err
	}
	if covered {
		return c.rejectInstantAdd("table is covered by CDC or a publication")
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

	if err = c.advanceLifecycleAdmissionSnapshot(); err != nil {
		return err
	}
	enabled, err := c.readInstantAddVariable(account)
	if err != nil {
		return err
	}
	if !enabled {
		return c.rejectInstantAdd(plan2.InstantAddDisabled)
	}
	return rel.AlterTable(ctx, nil, []*api.AlterTableReq{
		api.NewGuardedReplaceDefReq(live.DbId, live.TblId, live.Version,
			ownership.creator, ownership.owner, int64(ownership.createdTime), replace),
		api.NewAddColumnDefReq(live.DbId, live.TblId, replace.Cols[pos], add.Pos),
	})
}

func (c *Compile) rejectInstantAdd(reason string) error {
	stmt, ok := c.stmt.(*tree.AlterTable)
	if !ok {
		return plan2.InstantAddUnsupported(c.proc.Ctx, reason)
	}
	for _, option := range stmt.Options {
		if alg, ok := option.(*tree.AlterOptionAlgorithm); ok && strings.EqualFold(alg.Type, "INSTANT") {
			return plan2.InstantAddUnsupported(c.proc.Ctx, reason)
		}
	}
	c.forceCopyAddColumn = true
	return moerr.NewTxnNeedRetryWithDefChanged(c.proc.Ctx)
}

func (c *Compile) readInstantAddVariable(account uint32) (bool, error) {
	result, err := c.runSqlWithResult(fmt.Sprintf(
		"select variable_value from mo_catalog.mo_mysql_compatibility_mode where account_id = %d and system_variables = true and variable_name = 'enable_instant_add_column'",
		account), int32(catalog.System_Account))
	if err != nil {
		return false, err
	}
	defer result.Close()
	found, enabled := 0, false
	result.ReadRows(func(rows int, cols []*vector.Vector) bool {
		if rows != 0 {
			found += rows
			enabled = cols[0].GetStringAt(0) == "1"
		}
		return true
	})
	if found > 1 {
		return false, moerr.NewInternalError(c.proc.Ctx, "duplicate enable_instant_add_column catalog rows")
	}
	return enabled, nil
}

func InstantAddSourceCovered(ctx context.Context, proc *process.Process, account uint32, def *plan.TableDef) (bool, error) {
	value, ok := moruntime.ServiceRuntime(proc.GetService()).GetGlobalVariables(moruntime.InternalSQLExecutor)
	if !ok {
		return false, moerr.NewInternalError(ctx, "missing internal SQL executor for instant ADD COLUMN")
	}
	exec := value.(executor.SQLExecutor)
	opts := executor.Options{}.WithDisableIncrStatement().WithTxn(proc.GetTxnOperator()).WithAccountID(catalog.System_Account)
	pubs, err := exec.Exec(ctx, fmt.Sprintf(
		"select database_name, table_list from mo_catalog.mo_pubs where database_id = %d or (account_id = %d and database_name = '*')",
		def.DbId, account), opts)
	if err != nil {
		return false, err
	}
	defer pubs.Close()
	for _, bat := range pubs.Batches {
		for i := range bat.RowCount() {
			tables := bat.Vecs[1].GetStringAt(i)
			if bat.Vecs[0].GetStringAt(i) == pubsub.TableAll || tables == pubsub.TableAll ||
				slices.Contains(strings.Split(tables, pubsub.Sep), def.Name) {
				return true, nil
			}
		}
	}
	jobs, err := exec.Exec(ctx, fmt.Sprintf(
		"select tables, filters from mo_catalog.mo_cdc_task where account_id = %d", account), opts)
	if err != nil {
		return false, err
	}
	defer jobs.Close()
	for _, bat := range jobs.Batches {
		for i := range bat.RowCount() {
			var patterns cdc.PatternTuples
			if err = cdc.JsonDecode(bat.Vecs[0].GetStringAt(i), &patterns); err != nil {
				return false, err
			}
			if !patterns.CoversSource(def.DbName, def.Name) {
				continue
			}
			exclude := bat.Vecs[1].GetStringAt(i)
			if exclude == "" {
				return true, nil
			}
			excluded, err := regexp.MatchString(exclude, def.DbName+"."+def.Name)
			if err != nil || !excluded {
				return !excluded, err
			}
		}
	}
	return false, nil
}

// RejectEvolvedCDCTables serializes source admission with Instant ADD until
// the task-storage transaction commits. Its SQL connection can be on a
// different CN, so read the catalog through an explicitly fenced executor.
func RejectEvolvedCDCTables(
	ctx context.Context, tx taskservice.SqlExecutor, eng engine.Engine, service string,
	account uint32, sourcePatterns, excludePattern string,
) error {
	var patterns cdc.PatternTuples
	if err := cdc.JsonDecode(sourcePatterns, &patterns); err != nil {
		return err
	}
	if err := catalog.LockViewMetadataLifecycle(func(sql string) error {
		rows, err := tx.QueryContext(ctx, sql)
		if err != nil {
			return err
		}
		defer rows.Close()
		if !rows.Next() {
			if err := rows.Err(); err != nil {
				return err
			}
			return moerr.NewInternalError(ctx, "schema evolution lifecycle lock row is missing")
		}
		return rows.Close()
	}); err != nil {
		return err
	}
	barrier, ok := getLogtailReadBarrier(eng)
	if !ok {
		return moerr.NewInternalError(ctx, "CDC schema evolution logtail barrier is unavailable")
	}
	frontier, err := barrier.AcquireLogtailReadBarrier(ctx)
	if err != nil {
		return err
	}
	if frontier.IsEmpty() {
		return moerr.NewInternalError(ctx, "CDC schema evolution logtail barrier returned an empty timestamp")
	}
	value, ok := moruntime.ServiceRuntime(service).GetGlobalVariables(moruntime.InternalSQLExecutor)
	if !ok {
		return moerr.NewInternalError(ctx, "missing internal SQL executor for CDC schema evolution admission")
	}
	result, err := value.(executor.SQLExecutor).Exec(ctx, fmt.Sprintf(
		"select reldatabase, relname, extra_info from mo_catalog.mo_tables where account_id = %d", account),
		executor.Options{}.WithAccountID(catalog.System_Account).WithMinCommittedTS(frontier))
	if err != nil {
		return err
	}
	defer result.Close()
	for _, bat := range result.Batches {
		for i := range bat.RowCount() {
			db, table := bat.Vecs[0].GetStringAt(i), bat.Vecs[1].GetStringAt(i)
			if !patterns.CoversSource(db, table) {
				continue
			}
			if excludePattern != "" {
				excluded, err := regexp.MatchString(excludePattern, db+"."+table)
				if err != nil {
					return err
				}
				if excluded {
					continue
				}
			}
			var extra api.SchemaExtra
			if err := extra.Unmarshal(bat.Vecs[2].GetBytesAt(i)); err != nil {
				return err
			}
			if features.IsSchemaEvolved(extra.FeatureFlag) {
				return moerr.NewNotSupportedf(ctx, "CDC cannot include schema-evolved table %s.%s", db, table)
			}
		}
	}
	return nil
}
