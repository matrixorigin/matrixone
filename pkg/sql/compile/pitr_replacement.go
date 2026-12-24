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
	"github.com/matrixorigin/matrixone/pkg/defines"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec"
)

// Resolve the successor after the new catalog row has been published in this transaction.
func (c *Compile) rebindReplacedPitr(db, table string, oldID, logicalID uint64) error {
	ctx := c.proc.Ctx
	rel, err := colexec.GetNewRelation(c.e, db, table, c.proc.GetTxnOperator(), ctx)
	if err != nil {
		return err
	}
	return c.rebindTablePitr(pitrDrop{oldID, logicalID, db, table}, rel.GetTableID(ctx))
}

// The old physical ID and legacy logical ID identify the same policy even
// across a temporary rename. A zero successor denotes a DROP.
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
		drop.id = drop.logical
		pending[scope] = append(pending[scope], drop)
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

// RebindRestoredPitrs retires a dropped policy unless both the historical
// source and final target match. verifiedPolicy covers the CREATE commit gap.
func RebindRestoredPitrs(ctx context.Context, verifiedPolicy string, at, now int64, batchSize int, exec func(string) error) error {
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
			for i, drop := range chunk {
				ids[i] = strconv.FormatUint(drop.id, 10)
				match := fmt.Sprintf("p.obj_id = %d and p.database_name = '%s'", drop.id, sqlquote.EscapeString(drop.db))
				if !scope.database {
					match += " and p.table_name = '" + sqlquote.EscapeString(drop.table) + "'"
				}
				matches[i] = "(" + match + ")"
			}
			sql := fmt.Sprintf("update mo_catalog.mo_pitr p %s"+
				"left join mo_catalog.%s t on t.account_id = p.account_id and %s and (%s) and (ifnull(h.obj_id,p.obj_id) in (%s,%s) or cast(p.pitr_id as varchar(36)) = '%s') "+
				"set p.obj_id = ifnull(%s,p.obj_id), p.pitr_status = if(%s is null,0,1), "+
				"p.pitr_status_changed_time = if(%s is null,%d,p.pitr_status_changed_time) "+
				"where p.account_id = %d and p.level = '%s' and p.pitr_status = 1 and p.obj_id in (%s)",
				source, catalog, on, strings.Join(matches, " or "), sourceID, logical, sqlquote.EscapeString(verifiedPolicy), id, id, id, now, scope.account, level, strings.Join(ids, ","))
			if err := exec(sql); err != nil {
				return err
			}
		}
	}
	return nil
}
