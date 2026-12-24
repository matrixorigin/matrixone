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
	"strconv"
	"strings"

	"github.com/matrixorigin/matrixone/pkg/common/sqlquote"
)

// The replacement and its policy move commit together. GC also follows the
// previous versions of this policy by pitr_id for the entire retention range.
func (c *Compile) rebindTablePitr(account uint32, db, table string, oldID, newID uint64) error {
	if needSkipDbs[db] {
		return nil
	}
	return c.runSqlWithSystemTenant(fmt.Sprintf(
		"update mo_catalog.mo_pitr set obj_id = %d where account_id = %d and level = 'table' "+
			"and database_name = '%s' and table_name = '%s' and obj_id = %d and pitr_status = 1",
		newID, account, sqlquote.EscapeString(db), sqlquote.EscapeString(table), oldID))
}

type pitrRestoreKey struct{}
type pitrDrop struct {
	id        uint64
	db, table string
}
type pitrRestoreScope struct {
	account  uint32
	database bool
}

// WithPitrRestore collects only objects actually dropped by this RESTORE.
// Defer binding until all tables (including FK dependencies) have been rebuilt.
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
	return true
}

// PitrRestoreSource joins the name and the policy UUID at the clone timestamp.
// Before the CREATE commits only the unchanged physical ID can prove continuity.
func PitrRestoreSource(database bool, at int64) (joins, id string) {
	catalog, name, id := "mo_tables", "s.reldatabase = p.database_name and s.relname = p.table_name", "s.rel_id"
	if database {
		catalog, name, id = "mo_database", "s.datname = p.database_name", "s.dat_id"
	}
	return fmt.Sprintf("left join mo_catalog.mo_pitr {MO_TS = %d} h on h.pitr_id = p.pitr_id and h.account_id = p.account_id "+
		"left join mo_catalog.%s {MO_TS = %d} s on s.account_id = p.account_id and %s ", at, catalog, at, name), id
}

// RebindRestoredPitrs resolves the final target inside the restore transaction.
// A table absent at the restore point has no successor. Retire its policy
// exactly as a terminal DROP would. Never reactivate a previously retired row.
func RebindRestoredPitrs(ctx context.Context, at, now int64, batchSize int, exec func(string) error) error {
	pending, _ := ctx.Value(pitrRestoreKey{}).(map[pitrRestoreScope][]pitrDrop)
	for scope, drops := range pending {
		level, catalog, on, id := "table", "mo_tables", "t.reldatabase = p.database_name and t.relname = p.table_name", "t.rel_id"
		if scope.database {
			level, catalog, on, id = "database", "mo_database", "t.datname = p.database_name", "t.dat_id"
		}
		source, sourceID := PitrRestoreSource(scope.database, at)
		for chunk := range slices.Chunk(drops, batchSize) {
			// A rename preserves the physical ID but not the bound name.
			// Match both on the nullable side so a mismatch retires the
			// policy without lending it to a bystander at its former name.
			ids, matches := make([]string, len(chunk)), make([]string, len(chunk))
			for i, drop := range chunk {
				ids[i] = strconv.FormatUint(drop.id, 10)
				match := fmt.Sprintf("p.obj_id = %d and p.database_name = '%s'", drop.id, sqlquote.EscapeString(drop.db))
				if !scope.database {
					match += " and p.table_name = '" + sqlquote.EscapeString(drop.table) + "'"
				}
				matches[i] = "(" + match + ")"
			}
			sql := fmt.Sprintf("update mo_catalog.mo_pitr p %s"+
				"left join mo_catalog.%s t on t.account_id = p.account_id and %s and (%s) and %s = ifnull(h.obj_id,p.obj_id) "+
				"set p.obj_id = ifnull(%s,p.obj_id), p.pitr_status = if(%s is null,0,1), "+
				"p.pitr_status_changed_time = if(%s is null,%d,p.pitr_status_changed_time) "+
				"where p.account_id = %d and p.level = '%s' and p.pitr_status = 1 and p.obj_id in (%s)",
				source, catalog, on, strings.Join(matches, " or "), sourceID, id, id, id, now, scope.account, level, strings.Join(ids, ","))
			if err := exec(sql); err != nil {
				return err
			}
		}
	}
	return nil
}
