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

package frontend

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"sort"
	"strconv"
	"strings"

	"github.com/matrixorigin/matrixone/pkg/udf/udferr"
	"github.com/matrixorigin/matrixone/pkg/util/errutil"
	"github.com/matrixorigin/matrixone/pkg/util/json"

	planpb "github.com/matrixorigin/matrixone/pkg/pb/plan"
)

var errRoutineNamespaceBudget = udferr.New("routine namespace cache budget exceeded")

const maxRoutineNamespaceRows = 65536
const maxRoutineNamespaceBytes = 64 << 20

// readRoutineNamespaces reads the complete candidate set, not just matching
// signatures. The selected identity locates its database/name under the tenant
// context; all languages participate. Revision-local namespace_version remains
// immutable. The separate digest is state-based and naturally follows rollback,
// snapshot/PITR and clone publication without a second mutable catalog index.
func readRoutineNamespaces(ctx context.Context, bh BackgroundExec, ids []uint64, snapshot *planpb.Snapshot) (map[uint64]string, error) {
	bh.ClearExecResultSet()
	if err := bh.Exec(ctx, routineNamespacesSQL(ids, snapshot)); err != nil {
		return nil, err
	}
	rows, err := getResultSet(ctx, bh)
	if err != nil {
		return nil, err
	}
	row, err := candidateCatalogResultSet(rows, "routine namespaces")
	if err != nil {
		return nil, err
	}
	if row == nil {
		return map[uint64]string{}, nil
	}
	return decodeRoutineNamespaces(ctx, row)
}

func routineNamespacesSQL(ids []uint64, snapshot *planpb.Snapshot) string {
	values := make([]string, len(ids))
	for i, id := range ids {
		values[i] = strconv.FormatUint(id, 10)
	}
	suffix := ""
	if snapshot != nil && snapshot.TS != nil {
		suffix = moTimestampSQL(*snapshot.TS)
	}
	// Read both base and revision metadata: legacy SQL resolves the base, typed
	// SQL/Python resolves the immutable revision. Never drop an unmatching sibling.
	// The values are hashed here, not in SQL: hashing them in the catalog read
	// cost more than the rest of the read.
	return fmt.Sprintf(`select selected.function_id, f.function_id, f.active_revision, f.namespace_version,
 cast(f.args as varchar), f.body, f.language, f.rettype, f.db, f.sql_mode, f.security_type,
 cast(coalesce(r.args,'[]') as varchar), coalesce(r.body,''), coalesce(r.language,''), coalesce(r.rettype,''), coalesce(r.security_type,'')
 from (select db,name,min(function_id) as function_id from mo_catalog.mo_user_defined_function%s where function_id in (%s) group by db,name) selected
 join mo_catalog.mo_user_defined_function%s f on f.db=selected.db and f.name=selected.name
 left join mo_catalog.mo_function_revisions%s r on r.function_id=f.function_id and r.revision=f.active_revision and r.namespace_version=f.namespace_version
 limit %d;`, suffix, strings.Join(values, ","), suffix, suffix, maxRoutineNamespaceRows+1)
}

// routineNamespaceMember is one routine of a namespace (a database and name):
// its group (the namespace), identity and the twelve values of its base and
// active revision rows that the namespace state covers.
type routineNamespaceMember struct {
	group, id, activeRevision, namespaceVersion uint64
	fields                                      [12]string
}

func decodeRoutineNamespaces(ctx context.Context, rows ExecResult) (map[uint64]string, error) {
	if rows.GetRowCount() > maxRoutineNamespaceRows {
		return nil, errutil.WrapfCauseFirst(errRoutineNamespaceBudget, "namespace rows exceed %d", maxRoutineNamespaceRows)
	}
	members := make([]routineNamespaceMember, rows.GetRowCount())
	for row := range members {
		member := &members[row]
		for col, number := range []*uint64{&member.group, &member.id, &member.activeRevision, &member.namespaceVersion} {
			value, err := rows.GetUint64(ctx, uint64(row), uint64(col))
			if err != nil {
				return nil, err
			}
			*number = value
		}
		for col := range member.fields {
			value, err := rows.GetString(ctx, uint64(row), uint64(col+4))
			if err != nil {
				return nil, err
			}
			member.fields[col] = value
		}
	}
	return routineNamespaceStates(members)
}

// routineNamespaceStates is the state digest of each member's namespace.
func routineNamespaceStates(members []routineNamespaceMember) (map[uint64]string, error) {
	if len(members) > maxRoutineNamespaceRows {
		return nil, errutil.WrapfCauseFirst(errRoutineNamespaceBudget, "namespace rows exceed %d", maxRoutineNamespaceRows)
	}
	groups := make(map[uint64]map[uint64]string)
	remaining := maxRoutineNamespaceBytes
	for _, member := range members {
		var fields [12]string
		for col, value := range member.fields {
			if len(value) > remaining {
				return nil, errutil.WrapfCauseFirst(errRoutineNamespaceBudget, "namespace bytes exceed %d", maxRoutineNamespaceBytes)
			}
			remaining -= len(value)
			digest := sha256.Sum256([]byte(value))
			fields[col] = hex.EncodeToString(digest[:])
		}
		// JSON arrays give unambiguous length/escaping, with fixed version/domain.
		// Exclude selected id so different overloads in one namespace share a token.
		encoded, err := json.Marshal(struct {
			Version  int
			Identity [3]uint64
			Fields   [12]string
		}{1, [3]uint64{member.id, member.activeRevision, member.namespaceVersion}, fields})
		if err != nil {
			return nil, err
		}
		digest := sha256.Sum256(encoded)
		if groups[member.group] == nil {
			groups[member.group] = make(map[uint64]string)
		}
		if _, duplicate := groups[member.group][member.id]; duplicate {
			return nil, udferr.Newf("UNSUPPORTED_ROUTINE_VERSION: duplicate routine namespace member")
		}
		groups[member.group][member.id] = hex.EncodeToString(digest[:])
	}
	result := make(map[uint64]string, len(groups))
	for _, members := range groups {
		fingerprints := make([]string, 0, len(members))
		for _, fp := range members {
			fingerprints = append(fingerprints, fp)
		}
		sort.Strings(fingerprints)
		digest := sha256.Sum256([]byte("mo-routine-namespace-state/1\x00" + strings.Join(fingerprints, "")))
		for id := range members {
			result[id] = hex.EncodeToString(digest[:])
		}
	}
	return result, nil
}

// begin creates the catalog read transaction. Mark its internal SELECTs derived
// until finishTxn so READ COMMITTED cannot advance between enumeration, revision
// reads and the namespace fence. Restore before COMMIT/ROLLBACK and Close.
func pinRoutineCatalogReads(bh BackgroundExec) func() {
	if back, ok := bh.(*backExec); ok {
		previous := back.backSes.ReplaceDerivedStmt(true)
		return func() { back.backSes.ReplaceDerivedStmt(previous) }
	}
	// Non-engine executors are deterministic unit-test readers.
	return func() {}
}

func routineCatalogDatabaseID(ctx context.Context, bh BackgroundExec, database string, accountID uint32, snapshot *planpb.Snapshot) (uint64, error) {
	table := "mo_catalog.mo_database"
	if snapshot != nil && snapshot.TS != nil {
		table += moTimestampSQL(*snapshot.TS)
	}
	bh.ClearExecResultSet()
	if err := bh.Exec(ctx, fmt.Sprintf("select dat_id from %s where datname = '%s' and account_id = %d;", table, strings.ReplaceAll(database, "'", "''"), accountID)); err != nil {
		return 0, err
	}
	rows, err := getResultSet(ctx, bh)
	if err != nil {
		return 0, err
	}
	row, err := exactlyOneCatalogRow(ctx, rows, "routine database identity")
	if err != nil {
		return 0, err
	}
	return row.GetUint64(ctx, 0, 0)
}

func routineCatalogAccountID(sessionAccount uint32, snapshot *planpb.Snapshot) uint32 {
	if snapshot != nil && snapshot.Tenant != nil {
		return snapshot.Tenant.TenantID
	}
	return sessionAccount
}
