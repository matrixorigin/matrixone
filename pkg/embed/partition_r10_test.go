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

	"github.com/matrixorigin/matrixone/pkg/common/sqlquote"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/stretchr/testify/require"
)

func TestPartitionDDLR10Wire(t *testing.T) {
	runPartitionIndexWire(t, "partition_r10_", func(run partitionIndexWireRunner) {
		const unicode = "unicode_ci"
		for _, collation := range []string{"bin", "general_ci", unicode} {
			for _, layout := range []string{"plain", "partitioned"} {
				run("fresh_"+layout+"_"+collation, func(t *testing.T, writer, reader renameIndexSession) {
					partitioned := layout == "partitioned"
					createCollatedUnique(t, writer, collation, partitioned)
					checkCollatedUniqueWrites(t, writer, reader, collation, partitioned)
				})
			}
		}
		for _, verb := range []string{"modify", "change"} {
			for _, pair := range [][2]string{{unicode, "bin"}, {"bin", unicode}, {unicode, "general_ci"}, {"general_ci", unicode}} {
				from, to := pair[0], pair[1]
				clause := "MODIFY COLUMN s"
				if verb == "change" {
					// Keep the RANGE COLUMNS expression valid while exercising CHANGE.
					clause = "CHANGE COLUMN s s"
				}
				ddl := "ALTER TABLE u " + clause + " VARCHAR(16) COLLATE utf8mb4_" + to + " NOT NULL, ALGORITHM=COPY"
				scenario := verb + "_" + from + "_to_" + to
				run(scenario, func(t *testing.T, writer, reader renameIndexSession) {
					createCollatedUnique(t, writer, from, true)
					t.Log(ddl)
					writer.exec(t, ddl)
					checkCollatedUniqueWrites(t, writer, reader, to, true)
				})
				if to == unicode {
					run(scenario+"_rollback", func(t *testing.T, writer, reader renameIndexSession) {
						createCollatedUnique(t, writer, from, true)
						checkCollatedUniqueRollback(t, writer, reader, from, ddl)
						writer.exec(t, ddl)
						checkCollatedUniqueWrites(t, writer, reader, to, true)
					})
				}
			}
		}
		for _, collation := range []string{"bin", unicode} {
			run("surviving_"+collation, func(t *testing.T, writer, reader renameIndexSession) {
				createCollatedUnique(t, writer, collation, true)
				writer.exec(t, "ALTER TABLE u ADD COLUMN extra INT DEFAULT 7, ALGORITHM=COPY")
				require.Equal(t, []int{7, 7}, queryIntList(t, reader.ctx, reader.conn, "SELECT extra FROM u"))
				checkCollatedUniqueState(t, reader, collation, "uk", true, false)
				writer.exec(t, "ALTER TABLE u RENAME INDEX uk TO kept, ADD COLUMN note INT, ALGORITHM=COPY")
				checkCollatedUniqueState(t, reader, collation, "kept", true, false)
				old := reader.indexes(t, "u")[0].IndexTableName
				writer.exec(t, "ALTER TABLE u DROP INDEX kept")
				writer.exec(t, "ALTER TABLE u ADD UNIQUE INDEX kept(s)")
				checkCollatedUniqueState(t, reader, collation, "kept", true, false)
				require.NotEqual(t, old, reader.indexes(t, "u")[0].IndexTableName)
			})
		}
	})
}

func createCollatedUnique(t *testing.T, writer renameIndexSession, collation string, partitioned bool) {
	t.Helper()
	ddl := "CREATE TABLE u(s VARCHAR(16) COLLATE utf8mb4_" + collation + " NOT NULL, v INT, UNIQUE KEY uk(s))"
	if partitioned {
		ddl += " PARTITION BY RANGE COLUMNS(s) (PARTITION p0 VALUES LESS THAN ('m'), PARTITION p1 VALUES LESS THAN (MAXVALUE))"
	}
	writer.exec(t, ddl)
	writer.exec(t, "INSERT INTO u VALUES ('Apple',1),('zebra',3)")
}

func checkCollatedUniqueRollback(t *testing.T, writer, reader renameIndexSession, from, ddl string) {
	t.Helper()
	writer.exec(t, "INSERT INTO u VALUES ('apple',2)")
	checkCollatedUniqueState(t, reader, from, "uk", true, true)
	// This isolated database contains only the parent, two children and
	// their backing tables. Compare identities as well as visible rows.
	snapshot := func() [][][]string {
		t.Helper()
		return [][][]string{
			queryAllRowsStrings(t, reader.ctx, reader.conn, "SHOW CREATE TABLE u"),
			queryAllRowsStrings(t, reader.ctx, reader.conn, "SELECT relname,rel_id FROM mo_catalog.mo_tables WHERE reldatabase=DATABASE() ORDER BY rel_id"),
			queryAllRowsStrings(t, reader.ctx, reader.conn, "SELECT partition_name,partition_id FROM mo_catalog.mo_partition_tables WHERE primary_table_id="+renameTableID("u")+" ORDER BY partition_name"),
		}
	}
	before := snapshot()
	_, err := writer.conn.ExecContext(writer.ctx, ddl)
	t.Logf("%s with Apple and apple in p0 => %v", ddl, err)
	requireMySQLCode(t, err, 1062, ddl)
	require.Equal(t, before, snapshot())
	checkCollatedUniqueState(t, reader, from, "uk", true, true)
	writer.exec(t, "DELETE FROM u WHERE s='apple'")
	checkCollatedUniqueState(t, reader, from, "uk", true, false)
}

func checkCollatedUniqueWrites(t *testing.T, writer, reader renameIndexSession, collation string, partitioned bool) {
	t.Helper()
	// Exercise inserts before inspecting the physical layout. The original
	// and new keys must coexist under bin, and collide under Unicode CI.
	both := collation == "bin"
	if both {
		_, err := writer.conn.ExecContext(writer.ctx, "INSERT INTO u VALUES ('apple',2)")
		t.Logf("bin inserting apple after Apple => %v", err)
		require.NoError(t, err)
	}
	value := "Apple"
	if collation == "unicode_ci" {
		value = "apple"
	}
	_, err := writer.conn.ExecContext(writer.ctx, "INSERT INTO u VALUES ("+sqlquote.String(value)+",99)")
	t.Logf("%s duplicate %s => %v", collation, value, err)
	requireMySQLCode(t, err, 1062, collation+" duplicate "+value)
	require.Equal(t, "0", reader.value(t, "SELECT COUNT(*) FROM u WHERE v=99"))
	checkCollatedUniqueState(t, reader, collation, "uk", partitioned, both)
}

func checkCollatedUniqueState(t *testing.T, reader renameIndexSession, collation, name string, partitioned, both bool) {
	t.Helper()
	rows := func(q string) [][]string {
		t.Helper()
		return queryAllRowsStrings(t, reader.ctx, reader.conn, q)
	}
	columns := rows("SHOW FULL COLUMNS FROM u LIKE 's'")
	require.Len(t, columns, 1)
	require.Equal(t, "utf8mb4_"+collation, columns[0][2])
	// Freeze the utf8mb4_unicode_ci_v1 weights independently of the DML
	// transform. A raw VARCHAR key must expose the original UTF-8 bytes.
	weighted := collation == "unicode_ci"
	apple, zebra := "4170706C65", "7A65627261"
	if weighted {
		apple, zebra = "0E330FA70FA70F2E0E8B", "106A0E8B0E4A0FC00E33"
	}
	p0 := [][]string{{"Apple", "1"}}
	p0Keys := [][]string{{apple}}
	if both {
		p0 = append(p0, []string{"apple", "2"})
		p0Keys = append(p0Keys, []string{"6170706C65"})
	}
	p1 := [][]string{{"zebra", "3"}}
	p1Keys := [][]string{{zebra}}
	checkIndex := func(table string, keys [][]string) {
		t.Helper()
		defs := reader.indexes(t, table)
		require.Len(t, defs, 1, table)
		idx := defs[0]
		require.True(t, idx.Unique, table)
		require.Equal(t, name, idx.IndexName, table)
		require.Equal(t, []string{"s"}, idx.Parts, table)
		require.NotEmpty(t, idx.IndexTableName, table)
		raw := querySingleBytes(t, reader.ctx, reader.conn, "SELECT atttyp FROM mo_catalog.mo_columns WHERE attname='__mo_index_idx_col' AND att_relname_id="+renameTableID(idx.IndexTableName))
		var typ types.Type
		require.NoError(t, types.Decode(raw, &typ))
		got := rows("SELECT HEX(__mo_index_idx_col) FROM " + sqlquote.Ident(idx.IndexTableName))
		t.Logf("%s.%s collation=%s params=%q key=%s hex=%v", table, name, collation, idx.IndexAlgoParams, typ.DescString(), got)
		if weighted {
			require.JSONEq(t, `{"key_encoding":"utf8mb4_unicode_ci_v1"}`, idx.IndexAlgoParams, table)
			require.Equal(t, types.T_varbinary, typ.Oid, table)
		} else {
			require.Empty(t, idx.IndexAlgoParams, table)
			require.Equal(t, types.T_varchar, typ.Oid, table)
		}
		require.ElementsMatch(t, keys, got, table)
	}
	if partitioned {
		for i, part := range []string{"p0", "p1"} {
			child := reader.value(t, "SELECT partition_table_name FROM mo_catalog.mo_partition_tables WHERE primary_table_id="+renameTableID("u")+" AND partition_name="+sqlquote.String(part))
			checkIndex(child, [][][]string{p0Keys, p1Keys}[i])
			require.Equal(t, [][][]string{p0, p1}[i], rows("SELECT s,v FROM u PARTITION("+part+") ORDER BY v"))
		}
	}
	checkIndex("u", append(p0Keys, p1Keys...))
	require.Equal(t, append(p0, p1...), rows("SELECT s,v FROM u ORDER BY v"))
	var expected [][]string
	if weighted {
		expected = p0
	} else if both {
		expected = p0[1:]
	}
	for _, hint := range []string{"IGNORE INDEX", "FORCE INDEX"} {
		q := "SELECT s,v FROM u " + hint + "(" + name + ") WHERE s='apple'"
		require.Equal(t, expected, rows(q), q)
	}
}
