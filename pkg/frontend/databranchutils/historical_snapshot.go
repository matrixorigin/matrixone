// Copyright 2026 Matrix Origin
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package databranchutils

import (
	"fmt"
	"maps"
	"slices"
	"strconv"
	"strings"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/sqlquote"
)

// HistoricalSnapshotTable identifies a table visible within the scope of a
// named user snapshot at its exact catalog cut.
type HistoricalSnapshotTable struct {
	SnapshotTS int64
	AccountID  uint64
	DatabaseID uint64
	TableID    uint64
}

func catalogObjectIDsSQL(ids []uint64) string {
	values := make([]string, len(ids))
	for i, id := range ids {
		values[i] = strconv.FormatUint(id, 10)
	}
	return strings.Join(values, ",")
}

type historicalSnapshotScope struct {
	cluster   bool
	accounts  []uint64
	databases []uint64
	names     []string
	tables    []uint64
}

func (s historicalSnapshotScope) predicate() string {
	if s.cluster {
		return ""
	}
	var scopes []string
	if len(s.accounts) != 0 {
		scopes = append(scopes, "account_id in ("+catalogObjectIDsSQL(s.accounts)+")")
	}
	if len(s.databases) != 0 {
		scopes = append(scopes, "(reldatabase_id in ("+catalogObjectIDsSQL(s.databases)+") and reldatabase in ("+strings.Join(s.names, ",")+"))")
	}
	if len(s.tables) != 0 {
		ids := catalogObjectIDsSQL(s.tables)
		scopes = append(scopes, "(rel_logical_id in ("+ids+") or rel_id in ("+ids+"))")
	}
	return " and (" + strings.Join(scopes, " or ") + ")"
}

// HistoricalSnapshotSourcesForRetiredBranches removes account snapshots
// that cannot contain any candidate generation. The branch catalog records
// the destination account in Creator; zero or missing ownership leaves the
// lookup conservative.
func (d BranchReclaimDag) HistoricalSnapshotSourcesForRetiredBranches(
	sources []HistoricalSource, tableIDs []uint64,
) []HistoricalSource {
	if len(tableIDs) == 0 {
		return nil
	}
	owners := make(map[uint64]struct{})
	for _, id := range tableIDs {
		node, ok := d.Info[id]
		if !ok || node.Creator == 0 {
			return sources
		}
		owners[node.Creator] = struct{}{}
	}
	filtered := make([]HistoricalSource, 0, len(sources))
	for _, source := range sources {
		if source.UserSnapshot && source.Level == "account" && source.ObjectID != 0 {
			if _, ok := owners[source.ObjectID]; !ok {
				continue
			}
		}
		filtered = append(filtered, source)
	}
	return filtered
}

// HistoricalSnapshotTableQueries looks up actual catalog membership at each
// user snapshot. Multiple scopes at the same cut share one read. Different
// cuts require distinct statements because the executor shares its snapshot
// operator across scans in one statement. A nonzero logical ID also matches
// earlier physical generations of the same table.
func HistoricalSnapshotTableQueries(sources []HistoricalSource, tableIDs []uint64, logicalID uint64) []string {
	if len(tableIDs) == 0 {
		return nil
	}
	byTimestamp := make(map[int64]historicalSnapshotScope)
	for _, source := range sources {
		if !source.UserSnapshot {
			continue
		}
		scope := byTimestamp[source.OldestTS]
		switch source.Level {
		case "cluster":
			scope = historicalSnapshotScope{cluster: true}
		case "account":
			scope.accounts = append(scope.accounts, source.ObjectID)
		case "database":
			scope.databases = append(scope.databases, source.ObjectID)
			scope.names = append(scope.names, sqlquote.String(source.DatabaseName))
		case "table":
			scope.tables = append(scope.tables, source.ObjectID)
		default:
			continue
		}
		byTimestamp[source.OldestTS] = scope
	}
	if len(byTimestamp) == 0 {
		return nil
	}
	tables := "rel_id in (" + catalogObjectIDsSQL(tableIDs) + ")"
	if logicalID != 0 {
		tables = fmt.Sprintf("(%s or rel_logical_id = %d)", tables, logicalID)
	}
	reads := make([]string, 0, len(byTimestamp))
	for _, ts := range slices.Sorted(maps.Keys(byTimestamp)) {
		reads = append(reads, fmt.Sprintf(
			"select cast(%d as bigint), cast(account_id as bigint unsigned), reldatabase_id, rel_id "+
				"from %s.%s {MO_TS = %d} where %s%s",
			ts, catalog.MO_CATALOG, catalog.MO_TABLES, ts, tables, byTimestamp[ts].predicate(),
		))
	}
	return reads
}
