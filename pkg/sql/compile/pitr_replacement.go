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
	"context"
	"fmt"
	"slices"
	"strings"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/sqlquote"
	"github.com/matrixorigin/matrixone/pkg/defines"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec"
)

func (c *Compile) rebindReplacedPitr(db, table string, oldID, logicalID uint64) error {
	rel, err := colexec.GetNewRelation(c.e, db, table, c.proc.GetTxnOperator(), c.proc.Ctx)
	if err != nil {
		return err
	}
	return c.rebindTablePitr(pitrDrop{oldID, logicalID, db, table}, rel.GetTableID(c.proc.Ctx))
}

// Match physical and legacy logical IDs even across renames. A zero successor means DROP.
func (c *Compile) rebindTablePitr(old pitrDrop, newID uint64) error {
	if needSkipDbs[old.db] {
		return nil
	}
	account, err := defines.GetAccountId(c.proc.Ctx)
	if err != nil {
		return err
	}
	assignment := fmt.Sprintf("obj_id = %d", newID)
	if newID == 0 {
		if (old.logical != 0 && c.replacementTable.LogicalID == old.logical) || deferPitrDrop(c.proc.Ctx, account, old) {
			return nil
		}
		assignment = fmt.Sprintf("pitr_status = 0, pitr_status_changed_time = %d", c.proc.GetTxnOperator().SnapshotTS().PhysicalTime)
	}
	return c.runSqlWithSystemTenant(fmt.Sprintf(
		"update mo_catalog.mo_pitr set %s where account_id = %d and level = 'table' and pitr_status = 1 and obj_id in (%d,%d)",
		assignment, account, old.id, old.logical))
}

type pitrRestoreKey struct{}
type pitrDrop struct {
	id, logical uint64
	db, table   string
}
type pitrRestoreScope struct {
	account  uint32
	database bool
}

// WithPitrRestore defers dropped objects until all FK dependencies are rebuilt.
func WithPitrRestore(ctx context.Context) context.Context {
	return context.WithValue(ctx, pitrRestoreKey{}, make(map[pitrRestoreScope][]pitrDrop))
}

func deferPitrDrop(ctx context.Context, account uint32, drop pitrDrop) bool {
	pending, ok := ctx.Value(pitrRestoreKey{}).(map[pitrRestoreScope][]pitrDrop)
	if !ok || drop.id == 0 {
		return false
	}
	scope := pitrRestoreScope{account, drop.table == ""}
	pending[scope] = append(pending[scope], drop)
	if drop.logical != 0 && drop.logical != drop.id {
		pending[scope] = append(pending[scope], pitrDrop{id: drop.logical, db: drop.db, table: drop.table})
	}
	return true
}

// PitrRestoreSource joins the name and the policy UUID at the clone timestamp.
func PitrRestoreSource(database bool, at int64) (joins, id, logical string) {
	catalog, name, id, logical := "mo_tables", "s.reldatabase = p.database_name and s.relname = p.table_name", "s.rel_id", "s.rel_logical_id"
	if database {
		catalog, name, id, logical = "mo_database", "s.datname = p.database_name", "s.dat_id", "s.dat_id"
	}
	return fmt.Sprintf("left join mo_catalog.mo_pitr {MO_TS = %d} h on h.pitr_id = p.pitr_id and h.account_id = p.account_id "+
		"left join mo_catalog.%s {MO_TS = %d} s on s.account_id = p.account_id and %s ", at, catalog, at, name), id, logical
}

// RebindRestoredPitrs checks source and target. verifiedPolicy covers the CREATE commit gap.
func RebindRestoredPitrs(ctx context.Context, verifiedPolicy string, at, now int64, batchSize int, verify func(string) (map[string]bool, error), exec func(string) error) error {
	pending, _ := ctx.Value(pitrRestoreKey{}).(map[pitrRestoreScope][]pitrDrop)
	for scope, drops := range pending {
		level, catalog, on, id := "table", "mo_tables", "t.reldatabase = p.database_name and t.relname = p.table_name", "t.rel_id"
		if scope.database {
			level, catalog, on, id = "database", "mo_database", "t.datname = p.database_name", "t.dat_id"
		}
		source, sourceID, logical := PitrRestoreSource(scope.database, at)
		for chunk := range slices.Chunk(drops, batchSize) {
			// A rename preserves the physical ID but not the bound name.
			ids, matches := make([]string, len(chunk)), make([]string, len(chunk))
			var replacements []string
			for i, drop := range chunk {
				ids[i] = fmt.Sprint(drop.id)
				match := fmt.Sprintf("p.obj_id = %d and p.database_name = '%s'", drop.id, sqlquote.EscapeString(drop.db))
				if !scope.database {
					match += " and p.table_name = '" + sqlquote.EscapeString(drop.table) + "'"
				}
				matches[i] = "(" + match + ")"
				// A physical replacement before CREATE PITR leaves no policy
				// history for the old ID. Tie its logical ID to this exact binding.
				if !scope.database && drop.logical != 0 && drop.logical != drop.id {
					replacements = append(replacements, fmt.Sprintf("(%s and %d in (%s,ifnull(%s,0)))",
						match, drop.logical, sourceID, logical))
				}
			}
			filter := fmt.Sprintf("where p.account_id = %d and p.level = '%s' and p.pitr_status = 1 and p.obj_id in (%s)",
				scope.account, level, strings.Join(ids, ","))
			// A renamed object must retire its old policy without verifying
			// an unrelated snapshot object under the policy's original name.
			binding := strings.Join(matches, " or ")
			// A snapshot may predate the policy. After an earlier restore, the
			// current binding alone cannot identify the original source.
			candidates := fmt.Sprintf("select p.pitr_id, %s, ifnull(%s,0), p.account_id, p.database_name, if(p.level = 'table',p.table_name,'') from mo_catalog.mo_pitr p %s%s "+
				"and (%s) and h.obj_id is null and %s is not null and p.obj_id not in (%s,ifnull(%s,0))",
				sourceID, logical, source, filter, binding, sourceID, sourceID, logical)
			match := fmt.Sprintf("ifnull(h.obj_id,p.obj_id) in (%s,%s)", sourceID, logical)
			if len(replacements) > 0 {
				sameObject := "(" + strings.Join(replacements, " or ") + ")"
				candidates += " and not " + sameObject
				match += " or (h.obj_id is null and " + sameObject + ")"
			}
			bindings, err := verify(candidates)
			if err != nil {
				return err
			}
			// Missing history may be the result of GC. Abort the restore
			// transaction instead of silently retiring a live policy.
			verified := make([]string, 0, len(bindings))
			for policy, matched := range bindings {
				if !matched && policy != verifiedPolicy {
					return moerr.NewInternalErrorf(ctx, "cannot verify PITR policy %s for this restore; review and explicitly drop the affected PITR policy before retrying, or use a newer restore point", policy)
				}
				verified = append(verified, policy)
			}
			if len(verified) > 0 {
				for i, policy := range verified {
					verified[i] = "'" + sqlquote.EscapeString(policy) + "'"
				}
				match += " or (h.obj_id is null and cast(p.pitr_id as varchar(36)) in (" + strings.Join(verified, ",") + "))"
			}
			sql := fmt.Sprintf("update mo_catalog.mo_pitr p %s"+
				"left join mo_catalog.%s t on t.account_id = p.account_id and %s and (%s) and (%s) "+
				"set p.obj_id = ifnull(%s,p.obj_id), p.pitr_status = if(%s is null,0,1), "+
				"p.pitr_status_changed_time = if(%s is null,%d,p.pitr_status_changed_time) %s",
				source, catalog, on, binding, match, id, id, id, now, filter)
			if err := exec(sql); err != nil {
				return err
			}
		}
	}
	return nil
}
