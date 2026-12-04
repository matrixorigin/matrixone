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

func catalogObjectIDsSQL(ids []uint64) string {
	values := make([]string, len(ids))
	for i, id := range ids {
		values[i] = strconv.FormatUint(id, 10)
	}
	return strings.Join(values, ",")
}

// HistoricalDatabaseSnapshotTableQueries looks up the actual catalog membership
// at each candidate snapshot. Physical IDs are unique across catalog accounts.
// Each statement reads one timestamp because the executor shares its snapshot
// operator across scans in the same statement.
func HistoricalDatabaseSnapshotTableQueries(sources []HistoricalSource, tableIDs []uint64) []string {
	if len(tableIDs) == 0 {
		return nil
	}
	byTimestamp := make(map[int64]map[uint64]string)
	for _, source := range sources {
		if !source.UserSnapshot || source.Level != "database" || source.ObjectID == 0 {
			continue
		}
		if byTimestamp[source.OldestTS] == nil {
			byTimestamp[source.OldestTS] = make(map[uint64]string)
		}
		byTimestamp[source.OldestTS][source.ObjectID] = source.DatabaseName
	}
	if len(byTimestamp) == 0 {
		return nil
	}
	tables := catalogObjectIDsSQL(tableIDs)
	reads := make([]string, 0, len(byTimestamp))
	for _, ts := range slices.Sorted(maps.Keys(byTimestamp)) {
		databases := byTimestamp[ts]
		ids := slices.Sorted(maps.Keys(databases))
		names := make([]string, len(ids))
		for i, id := range ids {
			names[i] = sqlquote.String(databases[id])
		}
		reads = append(reads, fmt.Sprintf(
			"select rel_id from %s.%s {MO_TS = %d} "+
				"where reldatabase in (%s) and reldatabase_id in (%s) and rel_id in (%s)",
			catalog.MO_CATALOG, catalog.MO_TABLES, ts, strings.Join(names, ","),
			catalogObjectIDsSQL(ids), tables,
		))
	}
	return reads
}

// HistoricalSnapshotBranchIDs returns retired logical branches still visible
// through an explicit user snapshot. The branch's original fork can predate
// the snapshot, so these branches retain the component just like live branches.
func HistoricalSnapshotBranchIDs(
	sources []HistoricalSource, retired []uint64,
	loadDatabaseTables func([]HistoricalSource, []uint64) ([]uint64, error),
) (map[uint64]struct{}, error) {
	if len(retired) == 0 {
		return nil, nil
	}
	retiredIDs := make(map[uint64]struct{}, len(retired))
	for _, id := range retired {
		retiredIDs[id] = struct{}{}
	}
	owners := make(map[uint64]struct{})
	for _, source := range sources {
		if _, match := retiredIDs[source.ObjectID]; match && source.UserSnapshot && source.Level == "table" {
			owners[source.ObjectID] = struct{}{}
		}
	}
	tables, err := loadDatabaseTables(sources, retired)
	if err != nil {
		return nil, err
	}
	for _, id := range tables {
		owners[id] = struct{}{}
	}
	return owners, nil
}
