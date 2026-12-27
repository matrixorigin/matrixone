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
	"testing"

	"github.com/stretchr/testify/require"
)

func TestPartitionDDLR11Wire(t *testing.T) {
	runPartitionIndexWire(t, "partition_r11_", func(run partitionIndexWireRunner) {
		const unicode = "unicode_ci"
		modify := func(to, width string) string {
			return "ALTER TABLE u MODIFY COLUMN s VARCHAR(" + width + ") COLLATE utf8mb4_" + to + " NOT NULL"
		}
		for _, pair := range [][2]string{{unicode, "general_ci"}, {"general_ci", unicode}, {unicode, "bin"}, {"bin", unicode}} {
			from, to := pair[0], pair[1]
			direction := from + "_to_" + to
			for _, width := range []string{"16", "32"} {
				name := direction + "_" + width
				ddl := modify(to, width)
				run("truncate_"+name, func(t *testing.T, writer, reader renameIndexSession) {
					createCollatedUnique(t, writer, from, true)
					t.Log(ddl)
					writer.exec(t, ddl)
					_, err := writer.conn.ExecContext(writer.ctx, "ALTER TABLE u TRUNCATE PARTITION p0")
					t.Logf("TRUNCATE PARTITION p0 => %v", err)
					require.NoError(t, err)
					const q = "SELECT s,v FROM u PARTITION(p1)"
					got := queryAllRowsStrings(t, reader.ctx, reader.conn, q)
					t.Logf("%s => %v", q, got)
					require.Equal(t, [][]string{{"zebra", "3"}}, got)
					require.Equal(t, "0", reader.value(t, "SELECT COUNT(*) FROM u PARTITION(p0)"))
					writer.exec(t, "INSERT INTO u VALUES ('Apple',1)")
					checkImplicitModifyKeys(t, writer, reader, to, width)
				})
				run("add_"+name, func(t *testing.T, writer, reader renameIndexSession) {
					// Leave a finite last bound so ADD immediately follows MODIFY
					// and p0 retains the row backfilled by the replacement CREATE.
					writer.exec(t, "CREATE TABLE u(s VARCHAR(16) COLLATE utf8mb4_"+from+" NOT NULL, v INT, UNIQUE KEY uk(s)) PARTITION BY RANGE COLUMNS(s) (PARTITION p0 VALUES LESS THAN ('m'))")
					writer.exec(t, "INSERT INTO u VALUES ('Apple',1)")
					t.Log(ddl)
					writer.exec(t, ddl)
					writer.exec(t, "ALTER TABLE u ADD PARTITION (PARTITION p1 VALUES LESS THAN (MAXVALUE))")
					writer.exec(t, "INSERT INTO u VALUES ('zebra',3)")
					checkImplicitModifyKeys(t, writer, reader, to, width)
				})
				if to == unicode {
					run("rollback_"+name, func(t *testing.T, writer, reader renameIndexSession) {
						createCollatedUnique(t, writer, from, true)
						checkCollatedUniqueRollback(t, writer, reader, from, ddl)
						writer.exec(t, ddl)
						checkImplicitModifyKeys(t, writer, reader, to, width)
					})
				}
			}
			run("inplace_"+direction, func(t *testing.T, writer, reader renameIndexSession) {
				createCollatedUnique(t, writer, from, true)
				for _, width := range []string{"16", "32"} {
					ddl := modify(to, width) + ", ALGORITHM=INPLACE"
					_, err := writer.conn.ExecContext(writer.ctx, ddl)
					t.Logf("%s => %v", ddl, err)
					require.ErrorContains(t, err, "requires ALGORITHM=COPY", ddl)
				}
				checkCollatedUniqueState(t, reader, from, "uk", true, false)
			})
		}
		run("inplace_raw_unchanged", func(t *testing.T, writer, reader renameIndexSession) {
			writer.exec(t, "CREATE TABLE u(s VARCHAR(16) COLLATE utf8mb4_general_ci NOT NULL, v INT) PARTITION BY RANGE COLUMNS(s) (PARTITION p0 VALUES LESS THAN ('m'), PARTITION p1 VALUES LESS THAN (MAXVALUE))")
			writer.exec(t, "CREATE UNIQUE INDEX uk ON u(s)")
			writer.exec(t, "INSERT INTO u VALUES ('Apple',1),('zebra',3)")
			writer.exec(t, "INSERT INTO u VALUES ('apple',2)")
			checkCollatedUniqueState(t, reader, "general_ci", "uk", true, true)
			const ids = "SELECT relname,rel_id FROM mo_catalog.mo_tables WHERE reldatabase=DATABASE() ORDER BY rel_id"
			before := queryAllRowsStrings(t, reader.ctx, reader.conn, ids)
			writer.exec(t, modify("general_ci", "32")+", ALGORITHM=INPLACE")
			require.Equal(t, before, queryAllRowsStrings(t, reader.ctx, reader.conn, ids))
			checkModifiedVarcharWidth(t, reader, "32")
			checkCollatedUniqueState(t, reader, "general_ci", "uk", true, true)
		})
	})
}

func checkModifiedVarcharWidth(t *testing.T, reader renameIndexSession, width string) {
	t.Helper()
	columns := queryAllRowsStrings(t, reader.ctx, reader.conn, "SHOW FULL COLUMNS FROM u LIKE 's'")
	require.Len(t, columns, 1)
	require.Equal(t, "varchar("+width+")", columns[0][1])
}

func checkImplicitModifyKeys(t *testing.T, writer, reader renameIndexSession, to, width string) {
	t.Helper()
	checkModifiedVarcharWidth(t, reader, width)
	if to != "unicode_ci" {
		checkCollatedUniqueWrites(t, writer, reader, to, true)
		return
	}
	// Check the stored bytes before a case variant can be inserted under a
	// stale raw key. This also distinguishes backfill from duplicate checks.
	checkCollatedUniqueState(t, reader, to, "uk", true, false)
	_, err := writer.conn.ExecContext(writer.ctx, "INSERT INTO u VALUES ('apple',2)")
	t.Logf("unicode_ci inserting apple after Apple => %v", err)
	requireMySQLCode(t, err, 1062, "unicode_ci duplicate apple")
	require.Equal(t, [][]string{{"Apple", "1"}}, queryAllRowsStrings(t, reader.ctx, reader.conn, "SELECT s,v FROM u PARTITION(p0)"))
}
