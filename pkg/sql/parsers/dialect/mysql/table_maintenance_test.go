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

package mysql

import (
	"context"
	"fmt"
	"sort"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	"github.com/stretchr/testify/require"
)

func TestTableMaintenanceStatementsParseAndFormat(t *testing.T) {
	ctx := context.Background()
	cases := []struct {
		name   string
		input  string
		output string
	}{
		// CHECK TABLE
		{name: "check single", input: "CHECK TABLE t1", output: "check table t1"},
		{name: "check multi qualified", input: "CHECK TABLE t1, db1.t2, db2.t3", output: "check table t1, db1.t2, db2.t3"},
		{name: "check for upgrade", input: "CHECK TABLE t1 FOR UPGRADE", output: "check table t1 for upgrade"},
		{name: "check quick", input: "CHECK TABLE t1 QUICK", output: "check table t1 quick"},
		{name: "check fast", input: "CHECK TABLE t1 FAST", output: "check table t1 fast"},
		{name: "check medium", input: "CHECK TABLE t1 MEDIUM", output: "check table t1 medium"},
		{name: "check extended", input: "CHECK TABLE t1 EXTENDED", output: "check table t1 extended"},
		{name: "check changed", input: "CHECK TABLE t1 CHANGED", output: "check table t1 changed"},
		{name: "check mixed case multi options", input: "check table db1.t1, t2 Quick Fast Medium Extended Changed For Upgrade", output: "check table db1.t1, t2 quick fast medium extended changed for upgrade"},

		// OPTIMIZE TABLE
		{name: "optimize single", input: "OPTIMIZE TABLE t1", output: "optimize table t1"},
		{name: "optimize multi qualified", input: "OPTIMIZE TABLE t1, db1.t2", output: "optimize table t1, db1.t2"},
		{name: "optimize no_write_to_binlog", input: "OPTIMIZE NO_WRITE_TO_BINLOG TABLE t1", output: "optimize no_write_to_binlog table t1"},
		{name: "optimize no_write_to_binlog lower", input: "optimize no_write_to_binlog table db1.t1, t2", output: "optimize no_write_to_binlog table db1.t1, t2"},
		{name: "optimize local", input: "OPTIMIZE LOCAL TABLE t1, t2", output: "optimize local table t1, t2"},

		// REPAIR TABLE
		{name: "repair single", input: "REPAIR TABLE t1", output: "repair table t1"},
		{name: "repair multi qualified", input: "REPAIR TABLE t1, db1.t2", output: "repair table t1, db1.t2"},
		{name: "repair no_write_to_binlog", input: "REPAIR NO_WRITE_TO_BINLOG TABLE t1", output: "repair no_write_to_binlog table t1"},
		{name: "repair local", input: "REPAIR LOCAL TABLE t1", output: "repair local table t1"},
		{name: "repair quick", input: "REPAIR TABLE t1 QUICK", output: "repair table t1 quick"},
		{name: "repair extended", input: "REPAIR TABLE t1 EXTENDED", output: "repair table t1 extended"},
		{name: "repair use_frm", input: "REPAIR TABLE t1 USE_FRM", output: "repair table t1 use_frm"},
		{name: "repair all options", input: "REPAIR LOCAL TABLE db1.t1, t2 QUICK EXTENDED USE_FRM", output: "repair local table db1.t1, t2 quick extended use_frm"},
		{name: "repair reordered options", input: "repair no_write_to_binlog table t1 use_frm extended quick", output: "repair no_write_to_binlog table t1 use_frm extended quick"},

		// CHECKSUM TABLE / TABLES
		{name: "checksum single", input: "CHECKSUM TABLE t1", output: "checksum table t1"},
		{name: "checksum plural tables", input: "CHECKSUM TABLES t1, db1.t2", output: "checksum table t1, db1.t2"},
		{name: "checksum quick", input: "CHECKSUM TABLE t1 QUICK", output: "checksum table t1 quick"},
		{name: "checksum extended", input: "CHECKSUM TABLE t1, t2 EXTENDED", output: "checksum table t1, t2 extended"},
		{name: "checksum tables extended", input: "CHECKSUM TABLES db1.t1 EXTENDED", output: "checksum table db1.t1 extended"},

		// Replay-safe identifier quoting (spaces, doubled backticks, reserved words, apostrophes, semicolons, digits)
		{name: "check special identifiers", input: "CHECK TABLE `db name`.`t``name`, `select`.`order`, `t'quote`, `t;drop`, `123tbl` QUICK", output: "check table `db name`.`t``name`, `select`.`order`, `t'quote`, `t;drop`, `123tbl` quick"},
		{name: "optimize special identifiers", input: "OPTIMIZE LOCAL TABLE `db name`.`t``name`, `table`.`quick`", output: "optimize local table `db name`.`t``name`, `table`.`quick`"},
		{name: "repair special identifiers", input: "REPAIR NO_WRITE_TO_BINLOG TABLE `db;1`.`t'2`, `fast`.`use_frm` USE_FRM", output: "repair no_write_to_binlog table `db;1`.`t'2`, `fast`.`use_frm` use_frm"},
		{name: "checksum special identifiers", input: "CHECKSUM TABLE `db``a`.`t b`, `extended`.`changed` EXTENDED", output: "checksum table `db``a`.`t b`, `extended`.`changed` extended"},
		{name: "config quoted table and schema", input: "CHECKSUM TABLE `config`, `config`.`t1`", output: "checksum table `config`, `config`.t1"},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			stmt, err := ParseOne(ctx, tc.input, 1)
			require.NoError(t, err)
			formatted := tree.String(stmt, dialect.MYSQL)
			require.Equal(t, tc.output, formatted)

			// Round-trip formatted output back through the parser.
			reparsed, err := ParseOne(ctx, formatted, 1)
			require.NoError(t, err)
			require.Equal(t, tc.output, tree.String(reparsed, dialect.MYSQL))
		})
	}
}

func TestTableMaintenanceTimeTravelAndIcebergRefParse(t *testing.T) {
	ctx := context.Background()
	cases := []struct {
		sql        string
		wantAtTs   bool
		wantIceRef bool
	}{
		{sql: "CHECK TABLE t1 {snapshot = 'sp1'}", wantAtTs: true},
		{sql: "OPTIMIZE TABLE t1 FOR ICEBERG SNAPSHOT 123", wantIceRef: true},
		{sql: "REPAIR TABLE t1 FOR ICEBERG REF main", wantIceRef: true},
		{sql: "CHECKSUM TABLE t1 {snapshot = 'sp1'} FOR ICEBERG SNAPSHOT 456", wantAtTs: true, wantIceRef: true},
	}

	for _, tc := range cases {
		t.Run(tc.sql, func(t *testing.T) {
			stmt, err := ParseOne(ctx, tc.sql, 1)
			require.NoError(t, err)
			var tables tree.TableNames
			switch s := stmt.(type) {
			case *tree.CheckTableStmt:
				tables = s.Tables
			case *tree.OptimizeTableStmt:
				tables = s.Tables
			case *tree.RepairTableStmt:
				tables = s.Tables
			case *tree.ChecksumTableStmt:
				tables = s.Tables
			default:
				t.Fatalf("unexpected statement type %T", stmt)
			}
			require.Len(t, tables, 1)
			require.Equal(t, tc.wantAtTs, tables[0].AtTsExpr != nil)
			require.Equal(t, tc.wantIceRef, tables[0].IcebergRef != nil)
		})
	}
}

func TestTableMaintenanceInvalidSyntaxRejected(t *testing.T) {
	ctx := context.Background()
	invalid := []string{
		"CHECK TABLE",
		"CHECK TABLES t1",
		"CHECK TABLE t1 INVALID_OPT",
		"CHECK TABLE t1 `fast`",
		"CHECK TABLE t1 FOR",
		"OPTIMIZE TABLE",
		"OPTIMIZE TABLES t1",
		"OPTIMIZE BOGUS TABLE t1",
		"OPTIMIZE CONDITION TABLE t1",
		"OPTIMIZE `no_write_to_binlog` TABLE t1",
		"OPTIMIZE LOCAL NO_WRITE_TO_BINLOG TABLE t1",
		"OPTIMIZE TABLE t1 QUICK",
		"REPAIR TABLE",
		"REPAIR TABLES t1",
		"REPAIR BOGUS TABLE t1",
		"REPAIR CONDITION TABLE t1",
		"REPAIR TABLE t1 FAST",
		"REPAIR TABLE t1 `use_frm`",
		"CHECKSUM TABLE",
		"CHECKSUM LOCAL TABLE t1",
		"CHECKSUM TABLE t1 FAST",
		"CHECKSUM TABLE t1 QUICK EXTENDED",
	}

	for _, sql := range invalid {
		t.Run(sql, func(t *testing.T) {
			_, err := ParseOne(ctx, sql, 1)
			require.Error(t, err)
			require.Contains(t, err.Error(), "You have an error in your SQL syntax")
		})
	}
}

func TestTableMaintenanceContextualOptionsPreserveUnquotedIdentifiers(t *testing.T) {
	ctx := context.Background()
	stmts := []string{
		"CREATE ROLE fast",
		"CREATE ROLE medium",
		"CREATE ROLE changed",
		"CREATE ROLE use_frm",
		"CREATE TABLE fast (medium INT, changed INT, use_frm INT, optimize INT, repair INT, checksum INT)",
		"SELECT fast, medium, changed, use_frm, optimize, repair, checksum FROM fast AS medium",
		"CHECK TABLE fast, medium, changed, use_frm FAST MEDIUM CHANGED",
		"OPTIMIZE NO_WRITE_TO_BINLOG TABLE fast, optimize",
		"REPAIR LOCAL TABLE use_frm, repair USE_FRM",
		"CHECKSUM TABLE checksum, fast QUICK",
	}

	for _, sql := range stmts {
		t.Run(sql, func(t *testing.T) {
			stmt, err := ParseOne(ctx, sql, 1)
			require.NoError(t, err)
			require.NotNil(t, stmt)
		})
	}
}

func TestTableMaintenanceAllScannerKeywordsRoundTrip(t *testing.T) {
	ctx := context.Background()
	allKeywords := make([]string, 0, len(keywords))
	for kw := range keywords {
		allKeywords = append(allKeywords, kw)
	}
	sort.Strings(allKeywords)
	require.NotEmpty(t, allKeywords)
	require.Contains(t, allKeywords, "config")

	templates := []string{
		"CHECK TABLE `%s`",
		"CHECK TABLE db1.`%s`",
		"CHECK TABLE `%s`.t1",
		"CHECK TABLE `%s` QUICK",
		"OPTIMIZE TABLE `%s`",
		"OPTIMIZE TABLE db1.`%s`",
		"OPTIMIZE TABLE `%s`.t1",
		"REPAIR TABLE `%s`",
		"REPAIR TABLE db1.`%s`",
		"REPAIR TABLE `%s`.t1",
		"REPAIR TABLE `%s` QUICK",
		"CHECKSUM TABLE `%s`",
		"CHECKSUM TABLE db1.`%s`",
		"CHECKSUM TABLE `%s`.t1",
		"CHECKSUM TABLE `%s` EXTENDED",
	}

	for _, kw := range allKeywords {
		for _, tmpl := range templates {
			sql := fmt.Sprintf(tmpl, kw)
			stmt, err := ParseOne(ctx, sql, 1)
			require.NoError(t, err, "parse failed for %q", sql)

			formatted := tree.String(stmt, dialect.MYSQL)
			if kw == "config" && tmpl == "CHECKSUM TABLE `%s`" {
				require.Equal(t, "checksum table `config`", formatted, "scanner keyword config must be backtick-quoted on format")
			}
			reparsed, err := ParseOne(ctx, formatted, 1)
			require.NoError(t, err, "reparse failed for keyword %q: input=%q formatted=%q", kw, sql, formatted)
			require.Equal(t, formatted, tree.String(reparsed, dialect.MYSQL), "non-idempotent format for keyword %q: input=%q", kw, sql)
		}
	}
}
