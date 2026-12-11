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
	"encoding/hex"
	"fmt"
	"strings"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/pubsub"
	"github.com/matrixorigin/matrixone/pkg/common/sqlquote"
	"github.com/matrixorigin/matrixone/pkg/defines"
	"github.com/matrixorigin/matrixone/pkg/pb/api"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	plan2 "github.com/matrixorigin/matrixone/pkg/sql/plan"
	"github.com/matrixorigin/matrixone/pkg/util/executor"
)

// queryPublicationCopyColumnOrigins records only columns that the COPY plan
// maps from the actual source schema. Names and types alone also match a
// same-name DROP/ADD, which must receive its own identity.
func queryPublicationCopyColumnOrigins(old, next *plan.TableDef, extra *api.SchemaExtra, retained map[uint64]*plan.ColDef) map[string]api.CopyColumnIdentity {
	if old.GetTableType() != catalog.SystemOrdinaryRel || old.GetTblId() == 0 {
		return nil
	}
	nextByName := make(map[string]*plan.ColDef, len(next.GetCols()))
	for _, column := range next.GetCols() {
		if column != nil {
			nextByName[column.Name] = column
		}
	}
	origins := make(map[string]api.CopyColumnIdentity)
	for _, column := range old.GetCols() {
		if column == nil {
			continue
		}
		mapped := retained[column.ColId]
		if mapped == nil {
			continue
		}
		contract := pubsub.QueryPublicationColumn{Name: column.Name, Sequence: column.Seqnum, Type: column.Typ}
		contract.Type.Table = ""
		if contract.MatchesSourceType(column) && contract.MatchesSourceType(nextByName[mapped.Name]) {
			origins[strings.ToLower(mapped.Name)] = api.ResolveCopyColumnIdentity(extra, old.TblId, column.Seqnum)
		}
	}
	return origins
}

func queryPublicationCopyColumnChanges(old, next *plan.TableDef, retained map[uint64]*plan.ColDef) (changes map[string]*plan.ColDef, introduced bool) {
	nextColumns := make(map[string]*plan.ColDef, len(next.GetCols()))
	for _, col := range next.GetCols() {
		if col != nil && !col.Hidden && (col.GeneratedCol == nil || col.GeneratedCol.IsStored) {
			nextColumns[col.Name] = col
		}
	}
	for _, oldCol := range old.GetCols() {
		if oldCol == nil || oldCol.Hidden || oldCol.GeneratedCol != nil && !oldCol.GeneratedCol.IsStored {
			continue
		}
		copied := nextColumns[oldCol.Name]
		delete(nextColumns, oldCol.Name)
		if mapped := retained[oldCol.ColId]; mapped == nil || mapped.Name != oldCol.Name {
			copied = nil
		}
		contract := pubsub.QueryPublicationColumn{Name: oldCol.Name, Sequence: oldCol.Seqnum, Type: oldCol.Typ}
		contract.Type.Table = ""
		if !contract.MatchesSourceType(copied) {
			copied = nil
		} else if copied.Seqnum == oldCol.Seqnum {
			continue
		}
		if changes == nil {
			changes = make(map[string]*plan.ColDef)
		}
		changes[oldCol.Name] = copied
	}
	return changes, len(nextColumns) != 0
}

// rebindQueryPublicationCopyColumns uses the COPY mapping as proof that a
// column survives. A matching physical sequence alone cannot prove continuity.
func rebindQueryPublicationCopyColumns(
	ctx context.Context, publication string, definition *pubsub.QueryPublicationDefinition,
	old, next *plan.TableDef, changes map[string]*plan.ColDef,
) (bool, error) {
	if definition.Unavailable {
		return false, nil
	}
	for i := range definition.Sources {
		source := &definition.Sources[i]
		// A rename changes the frozen name's availability, but a later
		// rebuild under that new name must still preserve the column IDs.
		if source.LogicalID != plan2.SnapshotTableID(old) {
			continue
		}
		if !plan2.QueryPublicationSourceMatches(*source, old) {
			// The frozen contract no longer matches this logical source. A
			// COPY can reuse its old physical slot, so carry the stale state
			// forward explicitly before exposing the replacement table.
			definition.Unavailable = true
			return true, nil
		}
		changed := false
		for j := range source.Columns {
			column := &source.Columns[j]
			replacement, affected := changes[column.Name]
			if !affected {
				continue
			}
			if replacement == nil {
				return false, moerr.NewInvalidInputf(ctx,
					"cannot change source column %s.%s used by query publication %s", old.Name, column.Name, publication)
			}
			column.Sequence = replacement.Seqnum
			changed = true
		}
		if changed {
			source.PhysicalID = next.TblId
		}
		return changed, nil
	}
	return false, nil
}

func (c *Compile) reconcileQueryPublicationRebuiltColumns(old, next *plan.TableDef, retained map[uint64]*plan.ColDef) error {
	if old == nil || old.TableType != catalog.SystemOrdinaryRel || old.DbId == 0 {
		return nil
	}
	changes, introduced := queryPublicationCopyColumnChanges(old, next, retained)
	if len(changes) == 0 && !introduced {
		return nil
	}
	ctx := c.proc.Ctx
	accountID, err := defines.GetAccountId(ctx)
	if err != nil {
		return err
	}
	sysCtx := defines.AttachAccountId(ctx, catalog.System_Account)
	db, err := c.e.Database(sysCtx, catalog.MO_CATALOG, c.proc.GetTxnOperator())
	if err != nil {
		return err
	}
	rel, err := db.Relation(sysCtx, catalog.MO_PUBS, nil)
	if err != nil {
		return err
	}
	cols := rel.GetTableDef(sysCtx).GetCols()
	if plan2.FindColumn(cols, "scope_kind") == nil || plan2.FindColumn(cols, "query_definition") == nil {
		// An older schema cannot contain QUERY publications.
		return nil
	}
	query := fmt.Sprintf("select pub_name, query_definition from mo_catalog.mo_pubs where account_id = %d and database_id = %d and scope_kind = %d for update",
		accountID, old.DbId, pubsub.PublicationScopeQuery)
	opts := executor.StatementOption{}.WithDisableLog()
	result, err := c.runSqlWithResultAndOptions(query, sysAccountId, opts)
	if err != nil {
		return err
	}
	defer result.Close()
	for _, batch := range result.Batches {
		for row := 0; row < batch.RowCount(); row++ {
			publication := batch.Vecs[0].GetStringAt(row)
			definition, decodeErr := pubsub.DecodeQueryPublication(batch.Vecs[1].GetStringAt(row))
			if decodeErr != nil {
				// Already invalid catalog entries cannot grant source access.
				continue
			}
			changed, err := rebindQueryPublicationCopyColumns(ctx, publication, definition, old, next, changes)
			if err != nil {
				return err
			}
			if !changed {
				continue
			}
			raw, err := pubsub.MarshalQueryPublication(definition)
			if err != nil {
				return err
			}
			if len(raw) > pubsub.MaxStoredQueryPublicationDefinitionBytes {
				return moerr.NewInvalidInputf(ctx, "query publication %s definition is too large", publication)
			}
			update := fmt.Sprintf("update mo_catalog.mo_pubs set query_definition = unhex('%s') where account_id = %d and pub_name = %s",
				hex.EncodeToString(raw), accountID, sqlquote.String(publication))
			if err := c.runSqlWithAccountIdAndOptions(update, sysAccountId, opts); err != nil {
				return err
			}
		}
	}
	return nil
}
