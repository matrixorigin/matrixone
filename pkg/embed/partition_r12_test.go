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

package embed

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestPartitionDDLR12Wire(t *testing.T) {
	runPartitionIndexWire(t, "partition_r12_", func(run partitionIndexWireRunner) {
		const uk = ", UNIQUE KEY uk(s)"
		const add = "ADD UNIQUE KEY uk(s)"
		for _, layout := range []string{"plain", "part"} {
			partitioned := layout == "part"
			for _, pair := range [][2]string{{"general_ci", "unicode_ci"}, {"unicode_ci", "general_ci"}} {
				from, to := pair[0], pair[1]
				modify := "MODIFY COLUMN s VARCHAR(16) COLLATE utf8mb4_" + to + " NOT NULL"
				prefix := layout + "_to_" + to + "_"
				for _, mode := range []string{"default", "inplace"} {
					suffix := ""
					if mode == "inplace" {
						suffix = ", ALGORITHM=INPLACE"
					}
					for _, tc := range []struct{ name, keys, clauses string }{
						{"drop_index", uk, "DROP INDEX uk, " + modify},
						{"drop_key", uk, "DROP KEY uk, " + modify},
						{"rename_drop", uk, "RENAME INDEX uk TO uk2, DROP INDEX uk2, " + modify},
						{"modify_add", "", modify + ", " + add},
					} {
						run(prefix+mode+"_"+tc.name, func(t *testing.T, writer, reader renameIndexSession) {
							createCompoundAlterTable(t, writer, from, tc.keys, partitioned)
							ddl := "ALTER TABLE u " + tc.clauses + suffix
							checkCompoundAlter(t, writer, reader, ddl, to, partitioned, tc.keys == "")
						})
					}
					if to == "unicode_ci" {
						run(prefix+mode+"_rollback", func(t *testing.T, writer, reader renameIndexSession) {
							createCompoundAlterTable(t, writer, from, "", partitioned)
							writer.exec(t, "INSERT INTO u VALUES ('apple',2)")
							ddl := "ALTER TABLE u " + modify + ", " + add + suffix
							checkCompoundAlterFailure(t, writer, reader, ddl, partitioned, "")
							writer.exec(t, "DELETE FROM u WHERE v=2")
							checkCompoundAlter(t, writer, reader, ddl, to, partitioned, true)
						})
					}
				}
				// A UNIQUE already in scope when MODIFY runs still needs a rebuild.
				for _, tc := range []struct{ name, keys, first string }{
					{"add_first", "", add},
					{"surviving", ", UNIQUE KEY uk1(s), UNIQUE KEY uk2(s)", "DROP INDEX uk1"},
				} {
					run(prefix+tc.name, func(t *testing.T, writer, reader renameIndexSession) {
						createCompoundAlterTable(t, writer, from, tc.keys, partitioned)
						ddl := "ALTER TABLE u " + tc.first + ", " + modify
						checkCompoundAlterFailure(t, writer, reader, ddl+", ALGORITHM=INPLACE", partitioned, "requires ALGORITHM=COPY")
						checkCompoundAlterFailure(t, writer, reader, ddl, partitioned, "unsupported alter option in copy mode")
					})
				}
			}
		}
	})
}

func createCompoundAlterTable(t *testing.T, writer renameIndexSession, from, keys string, partitioned bool) {
	t.Helper()
	ddl := "CREATE TABLE u(s VARCHAR(16) COLLATE utf8mb4_" + from + " NOT NULL, v INT" + keys + ")"
	if partitioned {
		ddl += " PARTITION BY RANGE COLUMNS(s) (PARTITION p0 VALUES LESS THAN ('m'))"
	}
	writer.exec(t, ddl)
	writer.exec(t, "INSERT INTO u VALUES ('Apple',1)")
}

const compoundTables = "SELECT relname,rel_id FROM mo_catalog.mo_tables WHERE reldatabase=DATABASE() ORDER BY rel_id"
const compoundIndexes = "SELECT table_id,name,index_table_name,algo_params FROM mo_catalog.mo_indexes WHERE name IN ('uk','uk1','uk2') AND table_id IN (SELECT rel_id FROM mo_catalog.mo_tables WHERE reldatabase=DATABASE()) ORDER BY table_id,name"

func checkCompoundAlter(t *testing.T, writer, reader renameIndexSession, ddl, to string, partitioned, added bool) {
	t.Helper()
	rows := func(q string) [][]string {
		t.Helper()
		return queryAllRowsStrings(t, reader.ctx, reader.conn, q)
	}
	// Compare the original table and child identities separately from the
	// backing tables, which must disappear on DROP and appear on ADD.
	base := "SELECT relname,rel_id FROM mo_catalog.mo_tables WHERE reldatabase=DATABASE() AND relname='u'"
	if partitioned {
		base += " UNION ALL SELECT partition_table_name,partition_id FROM mo_catalog.mo_partition_tables WHERE primary_table_id=" + renameTableID("u")
	}
	before := rows(base)
	if partitioned {
		require.Len(t, before, 2)
	} else {
		require.Len(t, before, 1)
	}
	if !added {
		require.Len(t, rows(compoundTables), 2*len(before))
	}
	_, err := writer.conn.ExecContext(writer.ctx, ddl)
	t.Logf("%s => %v", ddl, err)
	require.NoError(t, err)
	require.ElementsMatch(t, before, rows(base))
	require.Equal(t, [][]string{{"Apple", "1"}}, rows("SELECT s,v FROM u"))
	show := strings.ToLower(rows("SHOW CREATE TABLE u")[0][1])
	t.Log(show)
	require.Contains(t, show, "collate utf8mb4_"+to)
	noIndex := func() {
		t.Helper()
		require.Empty(t, rows(compoundIndexes))
		require.ElementsMatch(t, rows(base), rows(compoundTables))
	}
	if added {
		require.Contains(t, show, "unique key `uk`")
	} else {
		require.NotContains(t, show, "unique")
		noIndex()
	}
	// Keep the backfilled p0 row until after checking the new p1 index.
	if partitioned {
		writer.exec(t, "ALTER TABLE u ADD PARTITION (PARTITION p1 VALUES LESS THAN (MAXVALUE))")
	}
	writer.exec(t, "INSERT INTO u VALUES ('zebra',3)")
	if added {
		checkCollatedUniqueState(t, reader, to, "uk", partitioned, false)
	} else {
		require.Equal(t, [][]string{{"Apple", "1"}, {"zebra", "3"}}, rows("SELECT s,v FROM u ORDER BY v"))
	}
	if partitioned {
		writer.exec(t, "ALTER TABLE u TRUNCATE PARTITION p0")
		require.Empty(t, rows("SELECT s,v FROM u PARTITION(p0)"))
		require.Equal(t, [][]string{{"zebra", "3"}}, rows("SELECT s,v FROM u PARTITION(p1)"))
		writer.exec(t, "INSERT INTO u VALUES ('Apple',1)")
	}
	if !added {
		noIndex()
		writer.exec(t, "INSERT INTO u VALUES ('Apple',2)")
		require.Equal(t, [][]string{{"Apple", "1"}, {"Apple", "2"}, {"zebra", "3"}}, rows("SELECT s,v FROM u ORDER BY v"))
		return
	}
	_, err = writer.conn.ExecContext(writer.ctx, "INSERT INTO u VALUES ('apple',2)")
	t.Logf("%s inserting apple after Apple => %v", to, err)
	if to == "unicode_ci" {
		requireMySQLCode(t, err, 1062, ddl)
	} else {
		require.NoError(t, err)
	}
	checkCollatedUniqueState(t, reader, to, "uk", partitioned, to != "unicode_ci")
}

func checkCompoundAlterFailure(t *testing.T, writer, reader renameIndexSession, ddl string, partitioned bool, reason string) {
	t.Helper()
	snapshot := func() [][][]string {
		t.Helper()
		queries := []string{"SHOW CREATE TABLE u", compoundTables, compoundIndexes, "SELECT s,v FROM u ORDER BY v"}
		if partitioned {
			queries = append(queries, "SELECT s,v FROM u PARTITION(p0) ORDER BY v")
		}
		var result [][][]string
		for _, q := range queries {
			result = append(result, queryAllRowsStrings(t, reader.ctx, reader.conn, q))
		}
		return result
	}
	before := snapshot()
	_, err := writer.conn.ExecContext(writer.ctx, ddl)
	t.Logf("%s with rows %v => %v", ddl, before[3], err)
	if reason == "" {
		requireMySQLCode(t, err, 1062, ddl)
		require.Equal(t, [][]string{{"Apple", "1"}, {"apple", "2"}}, before[3])
	} else {
		require.ErrorContains(t, err, reason, ddl)
	}
	require.Equal(t, before, snapshot())
}
