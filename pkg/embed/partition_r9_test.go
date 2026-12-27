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
	"context"
	"database/sql"
	"fmt"
	"testing"
	"time"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/sqlquote"
	"github.com/stretchr/testify/require"
)

type partitionIndexWireRunner func(string, func(*testing.T, renameIndexSession, renameIndexSession))

func runPartitionIndexWire(t *testing.T, prefix string, cases func(partitionIndexWireRunner)) {
	t.Helper()
	RunBaseClusterTests(t, func(cluster Cluster) {
		cn, err := cluster.GetCNService(0)
		require.NoError(t, err)
		db, err := sql.Open("mysql", fmt.Sprintf("dump:111@tcp(127.0.0.1:%d)/?charset=utf8mb4&timeout=10s", cn.GetServiceConfig().CN.Frontend.Port))
		require.NoError(t, err)
		defer db.Close()
		db.SetMaxIdleConns(0)

		run := func(name string, test func(*testing.T, renameIndexSession, renameIndexSession)) {
			t.Run(name, func(t *testing.T) {
				ctx, cancel := context.WithTimeout(t.Context(), 2*time.Minute)
				defer cancel()
				a, err := db.Conn(ctx)
				require.NoError(t, err)
				defer a.Close()
				b, err := db.Conn(ctx)
				require.NoError(t, err)
				defer b.Close()
				writer, reader := renameIndexSession{ctx, a}, renameIndexSession{ctx, b}
				database := prefix + name
				writer.exec(t, "CREATE DATABASE "+database)
				t.Cleanup(func() {
					clean, stop := context.WithTimeout(context.Background(), 30*time.Second)
					defer stop()
					_, err := db.ExecContext(clean, "DROP DATABASE "+database)
					require.NoError(t, err)
				})
				writer.exec(t, "USE "+database)
				reader.exec(t, "USE "+database)
				writer.exec(t, "SET SESSION mo_mysql_ddl_compat=0")
				test(t, writer, reader)
			})
		}
		cases(run)
	})
}

func TestPartitionDDLR9Wire(t *testing.T) {
	runPartitionIndexWire(t, "partition_r9_", func(run partitionIndexWireRunner) {
		for _, change := range []string{"add", "inline_add", "truncate_partition", "truncate_table", "copy", "redefine"} {
			run("unicode_"+change, func(t *testing.T, writer, reader renameIndexSession) {
				checkPartitionUnicodeReplay(t, writer, reader, change)
			})
		}
		for _, key := range []string{"create_unique", "inline_unique", "primary", "non_unique"} {
			for _, layout := range []string{"single", "multi"} {
				run("group_"+key+"_"+layout, func(t *testing.T, writer, reader renameIndexSession) {
					checkPartitionGroupBy(t, writer, reader, key, layout)
				})
			}
		}
	})
}

func checkPartitionUnicodeReplay(t *testing.T, writer, reader renameIndexSession, change string) {
	const columns = "CREATE TABLE u(s VARCHAR(16) COLLATE utf8mb4_unicode_ci NOT NULL, v INT"
	const first = ") PARTITION BY RANGE COLUMNS(s) (PARTITION p0 VALUES LESS THAN ('m')"
	const last = ", PARTITION p1 VALUES LESS THAN (MAXVALUE)"
	switch change {
	case "add":
		writer.exec(t, columns+first+")")
	case "inline_add":
		writer.exec(t, columns+", UNIQUE KEY uk(s)"+first+")")
	default:
		writer.exec(t, columns+first+last+")")
	}
	if change != "inline_add" {
		writer.exec(t, "CREATE UNIQUE INDEX uk ON u(s)")
	}

	// Older standalone UNIQUE keys store raw text. Inline keys and newer
	// standalone keys use weights. Freeze the original parent's representation
	// before any replacement can change both sides of the comparison.
	index := func(table string) (string, string) {
		t.Helper()
		defs := reader.indexes(t, table)
		require.Len(t, defs, 1, table)
		idx := defs[0]
		require.Equal(t, "uk", idx.IndexName, table)
		require.True(t, idx.Unique, table)
		require.NotEmpty(t, idx.IndexTableName, table)
		var encoding string
		if idx.IndexAlgoParams != "" {
			params, err := catalog.IndexParamsStringToMap(idx.IndexAlgoParams)
			require.NoError(t, err)
			encoding = params["key_encoding"]
		}
		typ := reader.value(t, "SELECT mo_show_visible_bin(atttyp,2) FROM mo_catalog.mo_columns WHERE attname='__mo_index_idx_col' AND att_relname_id="+renameTableID(idx.IndexTableName))
		t.Logf("%s.uk encoding=%q type=%s table=%s", table, encoding, typ, idx.IndexTableName)
		switch encoding {
		case "":
			require.Equal(t, "VARCHAR", typ, table)
		case "utf8mb4_unicode_ci_v1":
			require.Equal(t, "VARBINARY", typ, table)
		default:
			t.Fatalf("unexpected uk key encoding %q on %s", encoding, table)
		}
		return encoding, sqlquote.Ident(idx.IndexTableName)
	}
	original, _ := index("u")
	if change == "inline_add" {
		require.Equal(t, "utf8mb4_unicode_ci_v1", original)
	}
	want := [][]string{{"apple", "11"}, {"zebra", "22"}}
	insert := "INSERT INTO u(s,v) VALUES ('apple',11),('zebra',22)"
	if change == "redefine" {
		// Moving the bound from m to n must move melon from p1 to p0.
		insert = "INSERT INTO u(s,v) VALUES ('melon',11),('zebra',22)"
		want[0][0] = "melon"
	}
	if change == "add" || change == "inline_add" {
		writer.exec(t, "ALTER TABLE u ADD PARTITION (PARTITION p1 VALUES LESS THAN (MAXVALUE))")
	}
	writer.exec(t, insert)
	switch change {
	case "truncate_partition":
		writer.exec(t, "ALTER TABLE u TRUNCATE PARTITION p0")
		require.Equal(t, "0", reader.value(t, "SELECT COUNT(*) FROM u PARTITION(p0)"))
		writer.exec(t, "INSERT INTO u VALUES ('apple',11)")
	case "truncate_table":
		writer.exec(t, "TRUNCATE TABLE u")
		require.Equal(t, "0", reader.value(t, "SELECT COUNT(*) FROM u"))
		writer.exec(t, insert)
	case "copy":
		writer.exec(t, "ALTER TABLE u ADD COLUMN c INT, ALGORITHM=COPY")
		require.Equal(t, "2", reader.value(t, "SELECT COUNT(*) FROM u WHERE c IS NULL"))
	case "redefine":
		require.Equal(t, want, queryAllRowsStrings(t, reader.ctx, reader.conn, "SELECT s,v FROM u PARTITION(p1) ORDER BY v"))
		writer.exec(t, "ALTER TABLE u PARTITION BY RANGE COLUMNS(s) (PARTITION p0 VALUES LESS THAN ('n')"+last+")")
	}

	rows := func(q string) [][]string {
		t.Helper()
		got := queryAllRowsStrings(t, reader.ctx, reader.conn, q)
		t.Logf("%s => %v", q, got)
		return got
	}
	encoding, parent := index("u")
	require.Equal(t, original, encoding)
	combined := make([][]string, 0, 2)
	for i, part := range []string{"p0", "p1"} {
		table := reader.value(t, "SELECT partition_table_name FROM mo_catalog.mo_partition_tables WHERE primary_table_id="+renameTableID("u")+" AND partition_name="+sqlquote.String(part))
		encoding, child := index(table)
		require.Equal(t, original, encoding, part)
		require.NotEqual(t, parent, child)
		key := sqlquote.String(want[i][0])
		require.Equal(t, want[i:i+1], rows("SELECT s,v FROM u PARTITION("+part+")"))
		require.Equal(t, want[i:i+1], rows("SELECT s,v FROM u FORCE INDEX(uk) WHERE s="+key))
		if original != "" {
			key = "_unicode_ci_key(" + key + ")"
		}
		expected := []string{reader.value(t, "SELECT HEX("+key+")")}
		require.Equal(t, [][]string{expected}, rows("SELECT HEX(__mo_index_idx_col) FROM "+child), part)
		combined = append(combined, expected)
	}
	require.ElementsMatch(t, combined, rows("SELECT HEX(__mo_index_idx_col) FROM "+parent))
	_, err := writer.conn.ExecContext(writer.ctx, "INSERT INTO u(s,v) VALUES ('zebra',99)")
	requireMySQLCode(t, err, 1062, "duplicate in p1")
	require.Equal(t, want, rows("SELECT s,v FROM u ORDER BY v"))
}

func checkPartitionGroupBy(t *testing.T, writer, reader renameIndexSession, key, layout string) {
	reader.exec(t, "SET SESSION sql_mode='ONLY_FULL_GROUP_BY'")
	require.Equal(t, "ONLY_FULL_GROUP_BY", reader.value(t, "SELECT @@session.sql_mode"))
	ddl := "CREATE TABLE g(k INT NOT NULL, payload INT"
	switch key {
	case "primary":
		ddl += ", PRIMARY KEY(k)"
	case "inline_unique":
		ddl += ", UNIQUE KEY uk(k)"
	case "non_unique":
		ddl += ", KEY uk(k)"
	}
	if layout == "single" {
		ddl += ") PARTITION BY HASH(k) PARTITIONS 1"
	} else {
		ddl += ") PARTITION BY RANGE(k) (PARTITION p0 VALUES LESS THAN (10), PARTITION p1 VALUES LESS THAN (20), PARTITION p2 VALUES LESS THAN (30))"
	}
	writer.exec(t, ddl)
	if key == "create_unique" {
		writer.exec(t, "CREATE UNIQUE INDEX uk ON g(k)")
	}
	writer.exec(t, "INSERT INTO g VALUES (1,101)")
	all := [][]string{{"1", "101", "1"}}
	if layout == "multi" {
		writer.exec(t, "INSERT INTO g VALUES (11,111),(21,121)")
		all = append(all, []string{"11", "111", "1"}, []string{"21", "121", "1"})
	}
	check := func(selection string, expected [][]string) {
		t.Helper()
		q := "SELECT k, payload, COUNT(*) FROM g" + selection + " GROUP BY k"
		t.Log(q)
		if key == "non_unique" {
			_, err := reader.conn.ExecContext(reader.ctx, q)
			requireMySQLCode(t, err, 1055, q)
			return
		}
		got := queryAllRowsStrings(t, reader.ctx, reader.conn, q)
		t.Logf("%s => %v", q, got)
		require.ElementsMatch(t, expected, got, q)
	}
	check("", all)
	if layout == "multi" {
		check(" PARTITION(p0,p1)", all[:2])
		// A combined index on the parent would wrongly include p0.
		check(" PARTITION(p1,p2)", all[1:])
	}
	check(" PARTITION(p0)", all[:1])
}
