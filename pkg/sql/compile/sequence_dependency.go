// Copyright 2026 Matrix Origin
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package compile

import (
	"fmt"
	"slices"
	"strings"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/sqlquote"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/defines"
	"github.com/matrixorigin/matrixone/pkg/pb/api"
	"github.com/matrixorigin/matrixone/pkg/pb/lock"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	plan2 "github.com/matrixorigin/matrixone/pkg/sql/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function"
	"github.com/matrixorigin/matrixone/pkg/util/executor"
)

func tableDefaultSequenceNames(def *plan.TableDef) []string {
	var names []string
	for _, col := range def.GetCols() {
		names = plan2.DefaultSequenceNames(col.GetDefault().GetExpr(), names)
	}
	return names
}

// Defaults use the owning database, while a view captures the database that
// was current when it was authored. Restore can replay objects out of order.
func (c *Compile) validateSequenceReferences(owner string, def *plan.TableDef) error {
	dbName, names, err := c.pinSequenceReferences(owner, def)
	if err != nil {
		return err
	}
	return c.validatePinnedSequenceReferences(dbName, names)
}

func (c *Compile) validatePinnedSequenceReferences(dbName string, names []string) error {
	if len(names) == 0 {
		return nil
	}
	db, err := c.e.Database(c.proc.Ctx, dbName, c.proc.GetTxnOperator())
	if err != nil {
		// The target of CREATE VIEW can still exist after another session
		// drops the database selected by USE.
		if moerr.IsMoErrCode(err, moerr.OkExpectedEOB) {
			return moerr.NewBadDB(c.proc.Ctx, dbName)
		}
		return err
	}
	for _, name := range names {
		rel, err := db.Relation(c.proc.Ctx, name, nil)
		if err != nil {
			if moerr.IsMoErrCode(err, moerr.ErrNoSuchTable) {
				return moerr.NewNoSuchSequence(c.proc.Ctx, dbName, name)
			}
			return err
		}
		if rel.GetTableDef(c.proc.Ctx).GetTableType() != catalog.SystemSequenceRel {
			return moerr.NewNoSuchSequence(c.proc.Ctx, dbName, name)
		}
	}
	return nil
}

// pinSequenceReferences acquires the name and database locks without looking
// up the sequence rows. CREATE TABLE uses this before reserving the new
// relation name, then validates existence only after its IF NOT EXISTS check.
func (c *Compile) pinSequenceReferences(owner string, def *plan.TableDef) (string, []string, error) {
	if def == nil || c.proc.GetSessionInfo().IsRestore {
		return "", nil, nil
	}
	ctx := c.proc.Ctx
	dbName := owner
	var names []string
	if view := def.GetViewSql(); view != nil {
		var err error
		dbName, names, err = plan2.ViewSequenceNames(ctx, view.GetView(), c.getLower())
		if err != nil {
			return "", nil, err
		}
	} else {
		names = tableDefaultSequenceNames(def)
	}
	if len(names) == 0 {
		return "", nil, nil
	}
	if dbName == "" {
		return "", nil, moerr.NewNoDB(ctx)
	}
	if !c.disableLock && !c.proc.GetTxnOperator().Txn().IsPessimistic() {
		return "", nil, moerr.NewNotSupported(ctx, "named sequence dependencies require a pessimistic transaction")
	}
	if !c.disableLock && dbName != owner {
		if err := lockMoDatabase(c, dbName, lock.LockMode_Shared); err != nil {
			return "", nil, err
		}
	}
	// Keep each name pinned until commit so that removal cannot race a
	// definition that has passed validation but is not yet visible.
	for i, name := range names {
		names[i] = function.SequenceRelationName(c.proc, name)
	}
	slices.Sort(names)
	names = slices.Compact(names)
	var err error
	for _, name := range names {
		if !c.disableLock {
			if c.isLifecycleRC() {
				err = lockMoTable(c, dbName, name, lock.LockMode_Shared)
			} else {
				err = c.lockSequenceNameAtFixedSnapshot(dbName, name, lock.LockMode_Shared)
			}
			if err != nil {
				return "", nil, err
			}
		}
	}
	return dbName, names, nil
}

// SI can see a sequence already dropped before this statement took its
// shared lock, or miss a newly committed dependent on the exclusive side.
// Validate the grant watermark without advancing the caller's snapshot.
func (c *Compile) lockSequenceNameAtFixedSnapshot(db, name string, mode lock.LockMode) error {
	actor, err := defines.GetAccountId(c.proc.Ctx)
	if err != nil {
		return err
	}
	rel, err := getRelFromMoCatalog(c, catalog.MO_TABLES)
	if err != nil {
		return err
	}
	return c.lockCatalogNameForAdmission(rel, actor, []string{db, name}, mode)
}

// The caller holds an exclusive lock on the sequence name. A committed
// CREATE of a dependent did not change the sequence row itself, so the
// ordinary version check on that row alone cannot make it visible.
func (c *Compile) updateSequenceDependents(db, name, newName string) error {
	ctx := c.proc.Ctx
	actor, err := defines.GetAccountId(ctx)
	if err != nil {
		return err
	}
	if c.isLifecycleRC() {
		if err := c.advanceLifecycleAdmissionSnapshot(); err != nil {
			return err
		}
	} else if c.proc.GetTxnOperator().Txn().IsPessimistic() {
		if err := c.lockSequenceNameAtFixedSnapshot(db, name, lock.LockMode_Exclusive); err != nil {
			return err
		}
	}

	// Complete discovery before any replacement. A table can reference
	// the same sequence from more than one column or expression.
	var refs []sequenceDependent
	match := func(ref string) bool {
		return function.SequenceRelationName(c.proc, ref) == name
	}
	add := func(ref sequenceDependent) error {
		if newName == "" {
			// A temporary relation's physical name includes its session and CN.
			if !ref.view && defines.IsTempTableName(ref.name) {
				return moerr.NewInvalidInputf(ctx, "sequence %s.%s is referenced by a column default", db, name)
			}
			kind := "table"
			if ref.view {
				kind = "view"
			}
			return moerr.NewInvalidInputf(ctx, "sequence %s.%s is referenced by %s %s.%s", db, name, kind, ref.database, ref.name)
		}
		if len(refs) == 0 || refs[len(refs)-1].id != ref.id {
			// The catalog vectors are freed before we start the rewrites.
			ref.database = strings.Clone(ref.database)
			ref.name = strings.Clone(ref.name)
			refs = append(refs, ref)
		}
		return nil
	}
	for _, view := range []bool{false, true} {
		if err := c.scanSequenceDependents(actor, db, view, match, add); err != nil {
			return err
		}
	}
	for _, ref := range refs {
		if err := c.rewriteSequenceDependent(actor, ref, match, newName); err != nil {
			return err
		}
	}
	return nil
}

type sequenceDependent struct {
	id             uint64
	database, name string
	view           bool
	version        uint32
	ownership      *viewCatalogOwnership
}

// Use the ordinary catalog locks and a version-guarded metadata replacement.
// RENAME, all dependent definitions and any rollback share one transaction.
// Neither row data, object identities, grants nor view edges change.
func (c *Compile) rewriteSequenceDependent(actor uint32, ref sequenceDependent, match func(string) bool, newName string) error {
	ctx := c.proc.Ctx
	if err := lockMoDatabase(c, ref.database, lock.LockMode_Shared); err != nil {
		return err
	}
	if err := lockMoTable(c, ref.database, ref.name, lock.LockMode_Exclusive); err != nil {
		return err
	}
	db, err := c.e.Database(ctx, ref.database, c.proc.GetTxnOperator())
	if err != nil {
		if moerr.IsMoErrCode(err, moerr.OkExpectedEOB) {
			return moerr.NewTxnNeedRetryWithDefChanged(ctx)
		}
		return err
	}
	rel, err := db.Relation(ctx, ref.name, nil)
	if err != nil {
		if moerr.IsMoErrCode(err, moerr.ErrNoSuchTable) {
			return moerr.NewTxnNeedRetryWithDefChanged(ctx)
		}
		return err
	}
	live := rel.GetTableDef(ctx)
	if live == nil || live.TblId != ref.id || (live.ViewSql != nil) != ref.view {
		return moerr.NewTxnNeedRetryWithDefChanged(ctx)
	}
	// Only use ownership from the scan for the exact catalog version that
	// supplied it. A concurrent replacement can keep the same relation ID.
	if ref.ownership != nil && live.Version != ref.version {
		return moerr.NewTxnNeedRetryWithDefChanged(ctx)
	}
	if !ref.view {
		if err := lockTable(ctx, c.e, c.proc, rel, ref.database, true); err != nil {
			return err
		}
	}
	replacement := plan2.DeepCopyTableDef(live, true)
	changed, err := plan2.RenameSequenceReferences(ctx, replacement, c.getLower(), match, newName)
	if err != nil {
		return err
	}
	if !changed {
		return moerr.NewTxnNeedRetryWithDefChanged(ctx)
	}
	ownership := ref.ownership
	if ownership == nil {
		current, err := c.sequenceDependentOwnership(actor, live)
		if err != nil {
			return err
		}
		ownership = &current
	}
	return rel.AlterTable(ctx, nil, []*api.AlterTableReq{
		api.NewGuardedReplaceDefReq(live.DbId, live.TblId, live.Version, ownership.creator, ownership.owner, int64(ownership.createdTime), replacement),
	})
}

// Internal SQL runs with its own session ID. Only for the locked temporary
// relation, allow the ownership lookup by exact account, physical ID and kind.
// The caller's SQL and the catalog discovery queries keep normal visibility.
func (c *Compile) sequenceDependentOwnership(actor uint32, def *plan.TableDef) (viewCatalogOwnership, error) {
	if def.TableType == catalog.SystemTemporaryTable {
		ctx := c.proc.Ctx
		c.proc.Ctx = defines.AttachTemporaryTableAccess(ctx)
		defer func() { c.proc.Ctx = ctx }()
	}
	return c.loadRelationCatalogOwnership(actor, def.TblId, def.TableType)
}

// Read candidates from the transaction's catalog, including pre-upgrade
// definitions. The SQL predicates only narrow the scan. Check typed function
// arguments, never user strings or comments, before reporting a dependency.
func (c *Compile) scanSequenceDependents(actor uint32, db string, view bool,
	match func(string) bool, add func(sequenceDependent) error) error {
	const pageSize = 256
	var id uint64
	var ordinal int32
	lower := c.getLower()
	for {
		// View columns inherit source defaults as provenance, not as calls
		// performed by the view. Inspect their defining SELECT instead.
		// Read ownership in the same page to avoid a query per dependent.
		// The LEFT JOIN retains temporary defaults even when the internal
		// session cannot see the physical relation in mo_tables.
		query := fmt.Sprintf(`select att_relname_id,att_database,att_relname,att_default,
				t.rel_version,t.creator,t.owner,t.created_time,attnum
			from mo_catalog.mo_columns c left join mo_catalog.mo_tables t
				on c.account_id=t.account_id and c.att_relname_id=t.rel_id
			where c.account_id=%d and att_database=%s and atthasdef=1 and attisdropped=0
			and (att_relname_id>%d or (att_relname_id=%d and attnum>%d))
			and (t.relkind is null or t.relkind<>'%s')
			and (instr(att_default,'nextval')>0 or instr(att_default,'currval')>0 or instr(att_default,'setval')>0)
			order by att_relname_id,attnum limit %d`, actor, sqlquote.String(db), id, id, ordinal, catalog.SystemViewRel, pageSize)
		if view {
			query = fmt.Sprintf(`select rel_id,reldatabase,relname,viewdef,rel_version,creator,owner,created_time
				from mo_catalog.mo_tables
				where account_id=%d and relkind='%s' and rel_id>%d
				and (viewdef ilike '%%nextval%%' or viewdef ilike '%%currval%%' or viewdef ilike '%%setval%%')
				order by rel_id limit %d`, actor, catalog.SystemViewRel, id, pageSize)
		}
		result, err := c.runSqlWithResultAndOptions(query, NoAccountId, executor.StatementOption{}.WithDisableLog())
		if err != nil {
			return err
		}
		count := 0
		result.ReadRows(func(rows int, cols []*vector.Vector) bool {
			count += rows
			for i := 0; i < rows; i++ {
				id = executor.GetFixedRows[uint64](cols[0])[i]
				owner := cols[1].GetStringAt(i)
				source := owner
				var names []string
				if view {
					source, names, err = plan2.ViewSequenceNames(c.proc.Ctx, cols[3].GetStringAt(i), lower)
				} else {
					ordinal = executor.GetFixedRows[int32](cols[8])[i]
					var def plan.Default
					if err = def.UnmarshalBinary(cols[3].GetBytesAt(i)); err == nil {
						names = plan2.DefaultSequenceNames(def.Expr, nil)
					}
				}
				if err != nil {
					return false
				}
				if source != db || !slices.ContainsFunc(names, match) {
					continue
				}
				ref := sequenceDependent{id: id, database: owner, name: cols[2].GetStringAt(i), view: view}
				if !cols[4].IsNull(uint64(i)) {
					ref.version = executor.GetFixedRows[uint32](cols[4])[i]
					ref.ownership = &viewCatalogOwnership{
						creator:     executor.GetFixedRows[uint32](cols[5])[i],
						owner:       executor.GetFixedRows[uint32](cols[6])[i],
						createdTime: executor.GetFixedRows[types.Timestamp](cols[7])[i],
					}
				}
				if err = add(ref); err != nil {
					return false
				}
			}
			return true
		})
		result.Close()
		if err != nil || count < pageSize {
			return err
		}
	}
}
