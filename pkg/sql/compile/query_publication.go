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
	"encoding/hex"
	"encoding/json"
	"fmt"
	"reflect"
	"slices"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/pubsub"
	"github.com/matrixorigin/matrixone/pkg/common/sqlquote"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/defines"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	plan2 "github.com/matrixorigin/matrixone/pkg/sql/plan"
	"github.com/matrixorigin/matrixone/pkg/util/executor"
)

type queryPublicationDependencyRow struct{ name, definition string }

func queryPublicationDependencySource(database, name string, old *plan.TableDef) bool {
	return old != nil && !old.GetIsTemporary() && old.GetTableType() == catalog.SystemOrdinaryRel &&
		!catalog.IsSystemTable(old.TblId) && !catalog.IsHiddenTable(name) && !defines.IsTempTableName(name) &&
		!slices.Contains(sysDatabases, database)
}

func (c *Compile) lockQueryPublicationPublisher(account uint32) error {
	ctx := c.proc.Ctx
	if defines.QueryPublicationPublisherLocked(ctx, account) {
		return nil
	}
	c.proc.Ctx = defines.WithExactCatalogRows(ctx)
	defer func() { c.proc.Ctx = ctx }()
	result, err := c.runSqlWithResultAndOptions(pubsub.QueryPublicationPublisherLockSQL(account),
		int32(catalog.System_Account), executor.StatementOption{}.WithDisableLog())
	if err != nil {
		return err
	}
	defer result.Close()
	if result.AffectedRows != 1 {
		return moerr.NewTxnNeedRetry(ctx)
	}
	return nil
}

// Source DDL locks the publisher first, as DROP ACCOUNT already locks this
// row before entering its database and relation DDL.
func (c *Compile) lockQueryPublicationSource() error {
	account, err := defines.GetAccountId(c.proc.Ctx)
	if err != nil {
		return err
	}
	return c.lockQueryPublicationPublisher(account)
}

func (c *Compile) refreshQueryPublicationDependencySnapshot() error {
	txn := c.proc.GetTxnOperator().Txn()
	if shouldAdvanceAlterDataBranchLineageSnapshot(txn.IsPessimistic(), txn.IsRCIsolation()) {
		_, err := c.advanceAlterDataBranchLineageSnapshot()
		return err
	}
	return nil
}

func changesQueryPublicationSourceIdentity(actions []*plan.AlterTable_Action) bool {
	for _, action := range actions {
		switch action.GetAction().(type) {
		case *plan.AlterTable_Action_AlterName, *plan.AlterTable_Action_AlterRenameColumn, *plan.AlterTable_Action_AlterReplaceDef:
			return true
		}
	}
	return false
}

func (c *Compile) updateQueryPublicationDependencies(database, name string, old, replacement *plan.TableDef, mapping map[uint64]*plan.ColDef, renamed bool) error {
	if !queryPublicationDependencySource(database, name, old) {
		return nil
	}
	account, err := defines.GetAccountId(c.proc.Ctx)
	if err != nil {
		return err
	}
	opts := executor.StatementOption{}.WithDisableLog()
	sql := fmt.Sprintf("select pub_name,query_definition from mo_catalog.mo_pubs where account_id=%d and database_id=%d and scope_kind=%d",
		account, old.DbId, pubsub.PublicationScopeQuery)
	// Lock catalog rows before decoding them so ACCOUNT changes or DROP cannot
	// replace an observed row between comparison and the definition update.
	if c.proc.GetTxnOperator().Txn().IsPessimistic() {
		sql += " for update"
	}
	res, err := c.runSqlWithResultAndOptions(sql, int32(catalog.System_Account), opts)
	if err != nil {
		return err
	}
	var rows []queryPublicationDependencyRow
	res.ReadRows(func(n int, cols []*vector.Vector) bool {
		for i := 0; i < n; i++ {
			rows = append(rows, queryPublicationDependencyRow{cols[0].GetStringAt(i), cols[1].GetStringAt(i)})
		}
		return true
	})
	res.Close()
	for _, row := range rows {
		definition, err := pubsub.DecodeQueryPublication(row.definition)
		if err != nil {
			continue
		} // Already fails closed on reads.
		if !remapQueryPublicationSource(definition, name, old, replacement, mapping, renamed) {
			continue
		}
		raw, err := json.Marshal(definition)
		if err != nil {
			return err
		}
		if len(raw) > pubsub.MaxQueryPublicationDefinitionBytes {
			return moerr.NewInvalidInput(c.proc.Ctx, "query publication definition exceeds catalog limit after ALTER")
		}
		update := fmt.Sprintf("update mo_catalog.mo_pubs set query_definition=unhex('%s') where account_id=%d and pub_name=%s and scope_kind=%d",
			hex.EncodeToString(raw), account, sqlquote.String(row.name), pubsub.PublicationScopeQuery)
		if err := c.runSqlWithAccountIdAndOptions(update, int32(catalog.System_Account), opts); err != nil {
			return err
		}
	}
	return nil
}

// The database lock and the registration barrier have already been acquired.
// Recheck by catalog identity before any source relation is removed.
func (c *Compile) checkQueryPublicationBeforeDropDatabase(account uint32, id uint64, name string) error {
	sql := fmt.Sprintf("select 1 from mo_catalog.mo_pubs where account_id=%d and database_id=%d and scope_kind=%d limit 1",
		account, id, pubsub.PublicationScopeQuery)
	result, err := c.runSqlWithResultAndOptions(sql, int32(catalog.System_Account), executor.StatementOption{}.WithDisableLog())
	if err != nil {
		return err
	}
	defer result.Close()
	for _, rows := range result.Batches {
		if rows.RowCount() != 0 {
			return moerr.NewInternalErrorf(c.proc.Ctx, "can not drop database '%v' which is publishing", name)
		}
	}
	return nil
}

func remapQueryPublicationSource(definition *pubsub.QueryPublicationDefinition, name string, old, replacement *plan.TableDef, mapping map[uint64]*plan.ColDef, renamed bool) bool {
	for i := range definition.Sources {
		source := &definition.Sources[i]
		if source.Name != name || source.LogicalID != plan2.QueryPublicationLogicalID(old) || source.PhysicalID != old.TblId {
			continue
		}
		if renamed || replacement == nil || plan2.QueryPublicationLogicalID(replacement) != source.LogicalID {
			if len(source.Columns) == 0 {
				source.LogicalID = pubsub.InvalidQueryPublicationTable
			}
			changed := len(source.Columns) == 0
			for j := range source.Columns {
				if source.Columns[j].Sequence != pubsub.InvalidQueryPublicationColumn {
					source.Columns[j].Sequence = pubsub.InvalidQueryPublicationColumn
					changed = true
				}
			}
			return changed
		}
		changed := source.PhysicalID != replacement.TblId
		source.PhysicalID = replacement.TblId
		for j := range source.Columns {
			dep := &source.Columns[j]
			if dep.Sequence == pubsub.InvalidQueryPublicationColumn {
				continue
			}
			sequence := remapQueryPublicationColumn(*dep, old, replacement, mapping)
			if sequence != dep.Sequence {
				dep.Sequence = sequence
				changed = true
			}
		}
		return changed
	}
	return false
}

func remapQueryPublicationColumn(dep pubsub.QueryPublicationColumn, old, replacement *plan.TableDef, mapping map[uint64]*plan.ColDef) uint32 {
	before := plan2.FindColumn(old.Cols, dep.Name)
	after := plan2.FindColumn(replacement.Cols, dep.Name)
	if before == nil || after == nil || before.Seqnum != dep.Sequence ||
		!queryPublicationColumnMatches(before, dep) || !queryPublicationColumnMatches(after, dep) {
		return pubsub.InvalidQueryPublicationColumn
	}
	if old.TblId == replacement.TblId {
		if before.Seqnum == after.Seqnum {
			return after.Seqnum
		}
	} else {
		mapped := mapping[before.ColId]
		if mapped != nil && mapped.Name == after.Name && mapped.ColId == after.ColId {
			return after.Seqnum
		}
	}
	return pubsub.InvalidQueryPublicationColumn
}

func queryPublicationColumnMatches(col *plan.ColDef, dep pubsub.QueryPublicationColumn) bool {
	t := col.Typ
	t.Table = ""
	return !col.Hidden && (col.GeneratedCol == nil || col.GeneratedCol.IsStored) &&
		dep.Charset == pubsub.QueryPublicationCharset(t, false) && reflect.DeepEqual(dep.Type, t)
}
