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
	"slices"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/pubsub"
	"github.com/matrixorigin/matrixone/pkg/common/sqlquote"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/defines"
	"github.com/matrixorigin/matrixone/pkg/internal/sqlcompat"
	"github.com/matrixorigin/matrixone/pkg/pb/api"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/pb/txn"
	plan2 "github.com/matrixorigin/matrixone/pkg/sql/plan"
	"github.com/matrixorigin/matrixone/pkg/util/executor"
	"github.com/matrixorigin/matrixone/pkg/vm/engine"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/disttae"
)

type queryPublicationDependencyRow struct{ name, definition string }

func queryPublicationDependencySource(database, name string, old *plan.TableDef) bool {
	return old != nil && !old.GetIsTemporary() && old.GetTableType() == catalog.SystemOrdinaryRel &&
		!catalog.IsSystemTable(old.TblId) && !catalog.IsHiddenTable(name) && !defines.IsTempTableName(name) &&
		!slices.Contains(sysDatabases, database)
}

// queryPublicationCopyColumnOrigins uses the COPY plan's retained-column map.
// A column added by the same statement has no source, even if it reuses a name
// or sequence number that belonged to a dropped column.
func queryPublicationCopyColumnOrigins(old, replacement *plan.TableDef, extra *api.SchemaExtra, retained map[uint64]*plan.ColDef) map[string]api.CopyColumnIdentity {
	nextByName := make(map[string]*plan.ColDef, len(replacement.Cols))
	for _, column := range replacement.Cols {
		nextByName[column.Name] = column
	}
	origins := make(map[string]api.CopyColumnIdentity)
	for _, oldColumn := range old.Cols {
		mapped := retained[oldColumn.ColId]
		if mapped == nil {
			continue
		}
		if next := nextByName[mapped.Name]; next != nil {
			addQueryPublicationColumnOrigin(origins, old, oldColumn, next, extra)
		}
	}
	return origins
}

// Table restore and TRUNCATE reconstruct the verified source's schema. Unlike
// ALTER COPY, neither operation can introduce a new user column.
func queryPublicationRecreatedColumnOrigins(source, destination *plan.TableDef, extra *api.SchemaExtra) map[string]api.CopyColumnIdentity {
	byName := make(map[string]*plan.ColDef, len(source.Cols))
	for _, column := range source.Cols {
		byName[column.Name] = column
	}
	origins := make(map[string]api.CopyColumnIdentity)
	for _, column := range destination.Cols {
		if old := byName[column.Name]; old != nil {
			addQueryPublicationColumnOrigin(origins, source, old, column, extra)
		}
	}
	return origins
}

func addQueryPublicationColumnOrigin(origins map[string]api.CopyColumnIdentity, source *plan.TableDef, old, next *plan.ColDef, extra *api.SchemaExtra) {
	typ := old.Typ
	typ.Table = ""
	contract := pubsub.QueryPublicationColumn{Type: typ, Charset: pubsub.QueryPublicationCharset(typ, false)}
	// The source comes from the catalog. The destination can still be a DDL
	// plan whose Type.NotNullable has not been derived from its constraint.
	planned := *next
	planned.Typ.NotNullable = plan2.AlterCopyColumnNotNull(next)
	if contract.MatchesSourceColumn(old) && contract.MatchesSourceColumn(&planned) {
		logicalID := plan2.QueryPublicationLogicalID(source)
		origin := api.ResolveCopyColumnIdentity(extra, source.TblId, logicalID, old.Seqnum)
		if origin.UnknownAncestor && origin.PhysicalID == source.TblId {
			// A legacy TRUNCATE recorded its unchanged schema, before it
			// recorded individual column slots. Preserve the source name in
			// that schema because the reconstruction may compact sequences.
			if id, version := extra.TableTruncateOrigin(logicalID, source.TblId, source.Version); id != source.TblId {
				origin.TruncateOrigin = api.TruncateColumnIdentity{PhysicalID: id, SchemaVersion: version, Name: old.Name}
			}
		}
		origins[sqlcompat.ToLower(next.Name)] = origin
	}
}

func (c *Compile) lockQueryPublicationPublisher(account uint32) error {
	ctx := c.proc.Ctx
	if defines.QueryPublicationPublisherLocked(ctx, account) {
		return nil
	}

	// Pessimistic source DDL can share the publisher's lock. RC can
	// refresh, while SI validates the publisher version at its fixed snapshot.
	op := c.proc.GetTxnOperator()
	txn := op.Txn()
	shared := txn.IsPessimistic()
	sql := pubsub.QueryPublicationPublisherLockSQL(account)
	if shared {
		sql = pubsub.QueryPublicationPublisherShareSQL(account)
		if !txn.IsRCIsolation() {
			c.proc.Ctx = defines.WithQueryPublicationSourcePublisher(ctx, account)
			defer func() { c.proc.Ctx = ctx }()
		}
	}
	result, err := c.runExactQueryPublicationCatalogSQL(sql)
	if err != nil {
		return err
	}
	defer result.Close()
	if !shared {
		if result.AffectedRows != 1 {
			return moerr.NewTxnNeedRetry(ctx)
		}
		if txn.IsRCIsolation() {
			if ws, ok := op.GetWorkspace().(*disttae.Transaction); ok {
				ws.GuardQueryPublicationPublisher(account, txn.SnapshotTS)
			}
		}
		return nil
	}

	count := 0
	valid := false
	result.ReadRows(func(n int, cols []*vector.Vector) bool {
		count += n
		if count > 1 {
			return false
		}
		if n == 1 && !cols[0].IsNull(0) {
			valid = uint32(vector.GetFixedAtWithTypeCheck[int32](cols[0], 0)) == account
		}
		return true
	})
	if count != 1 || !valid {
		return moerr.NewTxnNeedRetry(ctx)
	}
	return nil
}

func (c *Compile) runExactQueryPublicationCatalogSQL(sql string) (executor.Result, error) {
	ctx := c.proc.Ctx
	c.proc.Ctx = defines.WithExactCatalogRows(ctx)
	defer func() { c.proc.Ctx = ctx }()
	return c.runSqlWithResultAndOptions(sql, int32(catalog.System_Account), executor.StatementOption{}.WithDisableLog())
}

// Pessimistic source DDL takes the publisher lock before its database and
// table locks. Optimistic SI and registration both write the same source
// index row. RC can move its snapshot and still uses the publisher barrier.
func (c *Compile) lockQueryPublicationSource(db engine.Database, def *plan.TableDef) error {
	if queryPublicationUsesSourceFence(c.proc.GetTxnOperator().Txn()) && disttae.CanRewriteQueryPublicationSourceIndex(db, def.LogicalId) {
		return nil
	}
	return c.lockQueryPublicationSourceAccount()
}

func (c *Compile) lockQueryPublicationSourceAccount() error {
	account, err := defines.GetAccountId(c.proc.Ctx)
	if err != nil {
		return err
	}
	return c.lockQueryPublicationPublisher(account)
}

func queryPublicationUsesSourceFence(meta txn.TxnMeta) bool {
	return meta.Mode == txn.TxnMode_Optimistic && meta.Isolation == txn.TxnIsolation_SI
}

// Direct DROP uses its source-key delete even when RC moves the snapshot.
// Use the publisher barrier when the index has no usable row for the source.
func (c *Compile) lockMissingQueryPublicationSourceIndex(database, name string, def *plan.TableDef) error {
	if !queryPublicationDependencySource(database, name, def) {
		return nil
	}
	if def.LogicalId == 0 {
		return c.lockQueryPublicationSourceAccount()
	}
	ctx := c.proc.Ctx
	db, err := c.e.Database(ctx, database, c.proc.GetTxnOperator())
	if moerr.IsMoErrCode(err, moerr.OkExpectedEOB) {
		return nil // DROP handles a database that is already gone.
	}
	if err != nil {
		return err
	}
	found, err := disttae.QueryPublicationSourceFence(ctx, db, name, def.LogicalId, false)
	if err != nil || found {
		return err
	}
	return c.lockQueryPublicationSourceAccount()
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
	filter := fmt.Sprintf("account_id=%d and database_id=%d and scope_kind=%d",
		account, old.DbId, pubsub.PublicationScopeQuery)
	// Registration is ordered against DDL by the account lock in pessimistic
	// mode or the source index write in optimistic mode. Scan candidates
	// without locking unrelated publications in this database.
	sql := "select pub_name,query_definition from mo_catalog.mo_pubs where " + filter + " order by pub_name"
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
	pessimistic := c.proc.GetTxnOperator().Txn().IsPessimistic()
	for _, row := range rows {
		definition, err := pubsub.DecodeQueryPublication(row.definition)
		if err != nil {
			continue
		} // Already fails closed on reads.
		if !remapQueryPublicationSource(definition, name, old, replacement, mapping, renamed) {
			continue
		}
		point := filter + " and pub_name=" + sqlquote.String(row.name)
		if pessimistic {
			// Another DDL may have updated a different source in the same
			// publication. Remap the locked version so both changes survive.
			// The inner executor returns retry errors to the owning statement
			// if locking refreshed its snapshot.
			var current string
			locked, err := c.runExactQueryPublicationCatalogSQL(
				"select query_definition from mo_catalog.mo_pubs where " + point + " for update")
			if err != nil {
				return err
			}
			locked.ReadRows(func(n int, cols []*vector.Vector) bool {
				if n == 0 {
					return true
				}
				current = cols[0].GetStringAt(0)
				return false
			})
			locked.Close()
			definition, err = pubsub.DecodeQueryPublication(current)
			if err != nil || !remapQueryPublicationSource(definition, name, old, replacement, mapping, renamed) {
				continue
			}
		}
		raw, err := json.Marshal(definition)
		if err != nil {
			return err
		}
		if len(raw) > pubsub.MaxQueryPublicationDefinitionBytes {
			return moerr.NewInvalidInput(c.proc.Ctx, "query publication definition exceeds catalog limit after ALTER")
		}
		update := fmt.Sprintf("update mo_catalog.mo_pubs set query_definition=unhex('%s') where %s",
			hex.EncodeToString(raw), point)
		updated, err := c.runExactQueryPublicationCatalogSQL(update)
		if err != nil {
			return err
		}
		updated.Close()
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
		!dep.MatchesSourceColumn(before) || !dep.MatchesSourceColumn(after) {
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
