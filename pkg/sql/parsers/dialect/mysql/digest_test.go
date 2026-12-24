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
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestComputeStatementDigestTextEquivalenceProperties(t *testing.T) {
	ctx := context.Background()

	// Property 1: Statements differing only in literals, IN/VALUES list length,
	// whitespace, comments, keyword case, trailing semicolon, or identifier
	// quoting must produce the exact same digest text.
	pairs := []struct {
		name     string
		sqlA     string
		sqlB     string
		sqlModeA string
		sqlModeB string
	}{
		{
			name: "literal values, keyword case, whitespace, identifier quoting, trailing semicolon",
			sqlA: "select a, MyCol from myTbl where id = 123 and col = 'alice'",
			sqlB: "SELECT   `a`,  `MyCol`  FROM  `myTbl`  WHERE `id` = 999 AND `col` = 'bob' ;",
		},
		{
			name: "ordinary comments stripped",
			sqlA: "SELECT /* block */ a -- line\nFROM t # hash\nWHERE b = 1",
			sqlB: "SELECT a FROM t WHERE b = 2",
		},
		{
			name: "unary signs on numeric literals collapse with positive literals",
			sqlA: "SELECT -1, +2.5, -0x10, +0b10 FROM t WHERE a = -42",
			sqlB: "SELECT 1, 3.5, 0x20, 0b11 FROM t WHERE a = 99",
		},
		{
			name: "chained unary signs on numeric literal collapse",
			sqlA: "SELECT - - 1",
			sqlB: "SELECT 1",
		},
		{
			name: "SELECT ALL modifier unary sign collapses",
			sqlA: "SELECT ALL -1",
			sqlB: "SELECT ALL 1",
		},
		{
			name: "SELECT DISTINCT and HIGH_PRIORITY modifiers unary sign collapses",
			sqlA: "SELECT HIGH_PRIORITY DISTINCT -1, +2",
			sqlB: "SELECT HIGH_PRIORITY DISTINCT 1, 3",
		},
		{
			name: "nested subquery IN list still collapses while keeping projection arity",
			sqlA: "SELECT * FROM (SELECT 1, 2 FROM t WHERE a IN (1)) AS dt",
			sqlB: "SELECT * FROM (SELECT 3, 4 FROM t WHERE a IN (5, 6, 7)) AS dt",
		},
		{
			name: "IN subquery inner IN literal list still collapses",
			sqlA: "SELECT * FROM t WHERE a IN (SELECT b FROM t2 WHERE c IN (1))",
			sqlB: "SELECT * FROM t WHERE a IN (SELECT b FROM t2 WHERE c IN (2, 3, 4))",
		},
		{
			name: "explicit AS single-quoted SELECT alias matches unquoted alias",
			sqlA: "SELECT a AS 'alias_col' FROM t",
			sqlB: "SELECT a AS alias_col FROM t",
		},
		{
			name: "explicit AS double-quoted SELECT alias matches unquoted alias",
			sqlA: `SELECT a AS "alias_col" FROM t`,
			sqlB: "SELECT a AS alias_col FROM t",
		},
		{
			name: "implicit single-quoted SELECT alias matches unquoted alias",
			sqlA: "SELECT a 'alias_col', 1 'num_col' FROM t",
			sqlB: "SELECT a alias_col, 2 num_col FROM t",
		},
		{
			name: "quoted alias on string literal keeps literal as placeholder and alias as ident",
			sqlA: "SELECT 'hello' AS 'greeting'",
			sqlB: "SELECT 'world' AS greeting",
		},
		{
			name: "nested subquery quoted SELECT alias matches unquoted alias",
			sqlA: "SELECT * FROM (SELECT a 'c1', b AS 'c2' FROM t) AS dt",
			sqlB: "SELECT * FROM (SELECT a c1, b AS c2 FROM t) AS dt",
		},
		{
			name: "implicit quoted alias after string literal matches unquoted alias",
			sqlA: "SELECT 'x' 'foo'",
			sqlB: "SELECT 'y' foo",
		},
		{
			name: "nonreserved keywords value and m match backticked column names",
			sqlA: "SELECT value + 1, m FROM t",
			sqlB: "SELECT `value` + 2, `m` FROM t",
		},
		{
			name: "IN list with parenthesized literal collapses length",
			sqlA: "SELECT a IN ((1), 2)",
			sqlB: "SELECT a IN ((1), 2, 3)",
		},
		{
			name: "VALUES ROW tuple list collapses length",
			sqlA: "INSERT INTO t VALUES ROW(1), ROW(2)",
			sqlB: "INSERT INTO t VALUES ROW(1), ROW(2), ROW(3)",
		},
		{
			name: "VALUES ROW multi-column tuple list collapses length",
			sqlA: "INSERT INTO t VALUES ROW(1, 'a'), ROW(2, 'b')",
			sqlB: "INSERT INTO t VALUES ROW(3, 'x'), ROW(4, 'y'), ROW(5, 'z')",
		},
		{
			name: "CTAS value-position NULL normalizes like literal",
			sqlA: "CREATE TABLE t AS SELECT NULL",
			sqlB: "CREATE TABLE t AS SELECT 1",
		},
		{
			name: "ordinary comment before optimizer hint preserves hint",
			sqlA: "SELECT /* ordinary */ /*+ MAX_EXECUTION_TIME(1000) */ 1",
			sqlB: "SELECT /*+ MAX_EXECUTION_TIME(2000) */ 2",
		},
		{
			name: "compound statement with internal semicolons normalizes",
			sqlA: "BEGIN SELECT 1; SELECT 2; END",
			sqlB: "BEGIN SELECT 3; SELECT 4; END;",
		},
		{
			name: "IN list length collapses",
			sqlA: "SELECT * FROM t WHERE a IN (1)",
			sqlB: "SELECT * FROM t WHERE a IN (1, 2, 3, 4, 5)",
		},
		{
			name: "single-column VALUES row count collapses",
			sqlA: "INSERT INTO t VALUES (1), (2)",
			sqlB: "INSERT INTO t VALUES (3), (4), (5), (6)",
		},
		{
			name: "multi-column VALUES row count collapses",
			sqlA: "INSERT INTO t (a, b) VALUES (1, 'x'), (2, 'y')",
			sqlB: "INSERT INTO t (a, b) VALUES (3, 'p'), (4, 'q'), (5, 'r')",
		},
		{
			name: "value-position NULL normalizes like other literals",
			sqlA: "SELECT NULL IS NULL",
			sqlB: "SELECT 1 IS NULL",
		},
		{
			name: "DDL expression default NULL normalizes like literal",
			sqlA: "CREATE TABLE t (a INT DEFAULT (NULL))",
			sqlB: "CREATE TABLE t (a INT DEFAULT (1))",
		},
		{
			name: "user variable names normalize identically",
			sqlA: "SELECT @u",
			sqlB: "SELECT @v",
		},
		{
			name: "scoped system variable scope case normalizes",
			sqlA: "SELECT @@GLOBAL.max_digest_length",
			sqlB: "SELECT @@global.max_digest_length",
		},
		{
			name: "optimizer hints normalize literals and case",
			sqlA: "SELECT /*+ max_execution_time(1000) */ 1",
			sqlB: "SELECT /*+ MAX_EXECUTION_TIME(2000) */ 2",
		},
		{
			name: "optimizer hint SET_VAR suffixed sizes normalize",
			sqlA: "SELECT /*+ SET_VAR(sort_buffer_size = 16M) */ 1",
			sqlB: "SELECT /*+ set_var(sort_buffer_size = 32k) */ 2",
		},
		{
			name: "optimizer hint signed worker limit",
			sqlA: "SELECT /*+ SET_VAR(query_max_workers=+2) */ 1",
			sqlB: "SELECT /*+ SET_VAR(query_max_workers=2) */ 1",
		},
		{
			name: "hint-shaped comment outside valid hint slot is stripped",
			sqlA: "SELECT 1 /*+ MAX_EXECUTION_TIME(1000) */",
			sqlB: "SELECT 1",
		},
		{
			name:     "ANSI_QUOTES double-quoted identifiers match backticked identifiers",
			sqlA:     `SELECT "ColA" FROM "TblB"`,
			sqlModeA: "ANSI_QUOTES",
			sqlB:     "SELECT `ColA` FROM `TblB`",
		},
		{
			name: "typed literal and quoted projection alias",
			sqlA: "SELECT DATE '2022-01-01' 'd', TIME '12:34:56' FROM t",
			sqlB: "SELECT DATE '2023-02-02' d, TIME '11:22:33' FROM t",
		},
		{
			name: "implicit returning alias matches quoted identifier",
			sqlA: "DELETE FROM t RETURNING a 'foo'",
			sqlB: "DELETE FROM t RETURNING a `foo`",
		},
		{
			name: "modifier independent of matching table alias",
			sqlA: "SELECT SQL_NO_CACHE -1 FROM t AS `sql_no_cache`",
			sqlB: "SELECT SQL_NO_CACHE 1 FROM t AS `sql_no_cache`",
		},
		{
			name: "offset column and clause in the same select",
			sqlA: "SELECT offset - 1 FROM t LIMIT 2 OFFSET 3",
			sqlB: "SELECT `offset` - 9 FROM t LIMIT 1 OFFSET 2",
		},
		{
			name: "nested literal parentheses in IN",
			sqlA: "SELECT a IN (((1)), 2)",
			sqlB: "SELECT a IN (((1)), 2, 3)",
		},
		{
			name: "wrapped VALUES rows",
			sqlA: "INSERT INTO t VALUES ((1)), ((2))",
			sqlB: "INSERT INTO t VALUES ((1)), ((2)), ((3))",
		},
		{
			name: "nested literal parentheses in ROW",
			sqlA: "INSERT INTO t VALUES ROW(((1)), ((NULL))), ROW(('x'), (-2))",
			sqlB: "INSERT INTO t VALUES ROW(3,4), ROW(5,6), ROW(7,8)",
		},
		{
			name: "standalone VALUES constructors",
			sqlA: "VALUES ROW(((1))), ROW((2))",
			sqlB: "VALUES ROW(3), ROW(4), ROW(5)",
		},
		{
			name: "qualified and unqualified identifiers with comments",
			sqlA: "SELECT offset, t./* a */offset FROM t 'offset'",
			sqlB: "SELECT `offset`, `t`.`offset` FROM `t` `offset`",
		},
		{
			name: "bare end column separate from case end",
			sqlA: "SELECT CASE WHEN end IS NULL THEN -1 ELSE end END FROM t",
			sqlB: "SELECT CASE WHEN `end` IS NULL THEN 2 ELSE `end` END FROM t",
		},
		{
			name: "contextual asof keyword case",
			sqlA: "SELECT * FROM l l asof JOIN r ON l.ts >= r.ts",
			sqlB: "SELECT * FROM l l ASOF JOIN r ON l.ts >= r.ts",
		},
		{
			name: "contextual asof alias",
			sqlA: "SELECT * FROM l asof JOIN r ON asof.k = r.k",
			sqlB: "SELECT * FROM l `asof` JOIN r ON `asof`.k = r.k",
		},
		{
			name: "contextual unpivot keyword case",
			sqlA: "SELECT u.* FROM t unpivot (v FOR k IN (a,b)) u",
			sqlB: "SELECT u.* FROM t UNPIVOT (v FOR k IN (a,b)) u",
		},
		{
			name: "contextual lock phrase keyword case",
			sqlA: "SELECT nowait FROM t FOR UPDATE nowait",
			sqlB: "SELECT `nowait` FROM t FOR UPDATE NOWAIT",
		},
		{
			name: "parenthesized numeric sign",
			sqlA: "SELECT -((1))",
			sqlB: "SELECT +((2))",
		},
		{
			name: "nested numeric signs with parentheses",
			sqlA: "SELECT -(-1), -((+2.5)), + - ((0x11)), - /*c*/ (0b10)",
			sqlB: "SELECT (2), ((3.5)), ((0x12)), (0b11)",
		},
		{
			name: "date literal IN list",
			sqlA: "SELECT a IN (DATE '2022-01-01', DATE '2022-02-02') FROM t",
			sqlB: "SELECT a IN (DATE '2022-01-01', DATE '2022-02-02', DATE '2022-03-03') FROM t",
		},
		{
			name: "date literal VALUES rows",
			sqlA: "INSERT INTO t VALUES (DATE '2022-01-01'), (DATE '2022-02-02')",
			sqlB: "INSERT INTO t VALUES (DATE '2022-01-01'), (DATE '2022-02-02'), (DATE '2022-03-03')",
		},
		{
			name: "parenthesized time literals",
			sqlA: "SELECT a IN (((TIME '12:00:00')), TIME '13:00:00')",
			sqlB: "SELECT a IN (TIME '14:00:00')",
		},
		{
			name: "timestamp literal constructors",
			sqlA: "VALUES ROW(TIMESTAMP '2022-01-01 12:00:00',1), ROW(TIMESTAMP '2022-01-02 12:00:00',2)",
			sqlB: "VALUES ROW(TIMESTAMP '2022-01-01 12:00:00',1), ROW(TIMESTAMP '2022-01-02 12:00:00',2), ROW(TIMESTAMP '2022-01-03 12:00:00',3)",
		},
		{
			name: "hint after a numeric sign is outside the statement hint slot",
			sqlA: "SELECT - /*+ NO_INDEX(t) */ (1)",
			sqlB: "SELECT (2)",
		},
		{
			name: "scalar INSERT hint",
			sqlA: "SELECT INSERT /*+ MAX_EXECUTION_TIME(1000) */ ('abc', 1, 1, 'z')",
			sqlB: "SELECT INSERT('abc', 1, 1, 'z')",
		},
		{
			name: "scalar REPLACE hint",
			sqlA: "SELECT REPLACE /*+ NO_INDEX(t) */ ('abc','a','b')",
			sqlB: "SELECT REPLACE('abc','a','b')",
		},
		{
			name: "locking clause hint",
			sqlA: "SELECT a FROM t FOR UPDATE /*+ NO_INDEX(t) */",
			sqlB: "SELECT a FROM t FOR UPDATE",
		},
		{
			name: "duplicate key action hint",
			sqlA: "INSERT INTO t VALUES (1) ON DUPLICATE KEY UPDATE /*+ NO_INDEX(t) */ a=1",
			sqlB: "INSERT INTO t VALUES (2) ON DUPLICATE KEY UPDATE a=2",
		},
		{
			name: "primary index hint",
			sqlA: "SELECT a FROM t FORCE INDEX FOR ORDER BY (primary) ORDER BY a",
			sqlB: "SELECT a FROM t FORCE INDEX FOR ORDER BY (`primary`) ORDER BY a",
		},
		{
			name: "primary last in index list",
			sqlA: "SELECT a FROM t USE INDEX (i, primary)",
			sqlB: "SELECT a FROM t USE INDEX (i, `primary`)",
		},
		{
			name: "primary first in index list",
			sqlA: "SELECT a FROM t IGNORE INDEX (primary, i)",
			sqlB: "SELECT a FROM t IGNORE INDEX (`primary`, i)",
		},
		{
			name: "binary string IN list",
			sqlA: "SELECT a IN (_binary 'a') FROM t",
			sqlB: "SELECT a IN (_binary 'a', _binary 'b') FROM t",
		},
		{
			name: "binary hex IN list",
			sqlA: "SELECT a IN ((_binary X'61')) FROM t",
			sqlB: "SELECT a IN (_binary X'61', _binary 0x62) FROM t",
		},
		{
			name: "binary string VALUES rows",
			sqlA: "INSERT INTO t VALUES (_binary 'a'), (_binary 'b')",
			sqlB: "INSERT INTO t VALUES (_binary 'a'), (_binary 'b'), (_binary 'c')",
		},
		{
			name: "binary hex VALUES constructors",
			sqlA: "VALUES ROW(_binary X'61', 1), ROW(_binary X'62', 2)",
			sqlB: "VALUES ROW(_binary X'61', 1), ROW(_binary X'62', 2), ROW(_binary X'63', 3)",
		},
		{
			name: "role rename",
			sqlA: "ALTER ROLE 'alice' RENAME TO 'bob'",
			sqlB: "ALTER ROLE alice RENAME TO `bob`",
		},
		{
			name: "user host quoting",
			sqlA: "CREATE USER 'alice'@'host1' IDENTIFIED BY 'one'",
			sqlB: "CREATE USER `alice`@`host1` IDENTIFIED BY 'two'",
		},
		{
			name: "branch snapshot names",
			sqlA: "DATA BRANCH PICK t INTO u BETWEEN SNAPSHOT 's1' AND 's2'",
			sqlB: "DATA BRANCH PICK t INTO u BETWEEN SNAPSHOT s1 AND s2",
		},
		{
			name: "branch snapshot names with keys",
			sqlA: "DATA BRANCH PICK t INTO u BETWEEN SNAPSHOT 's1' AND 's2' KEYS (1)",
			sqlB: "DATA BRANCH PICK t INTO u BETWEEN SNAPSHOT s1 AND s2 KEYS (2)",
		},
		{
			name: "iceberg snapshot values",
			sqlA: "SELECT * FROM t FOR ICEBERG SNAPSHOT '123'",
			sqlB: "SELECT * FROM t FOR ICEBERG SNAPSHOT '456'",
		},
		{
			name: "literal row IN list length",
			sqlA: "SELECT (a,b) IN ((1,2),(3,4)) FROM t",
			sqlB: "SELECT (a,b) IN ((1,2),(3,4),(5,6)) FROM t",
		},
		{
			name: "single literal row and parenthesized rows",
			sqlA: "SELECT (a,b) NOT IN (((-1, NULL)))",
			sqlB: "SELECT (a,b) NOT IN ((DATE '2022-01-01', (_binary 'x')), ((3), +4))",
		},
		{
			name: "explicit literal rows",
			sqlA: "SELECT (a,b) IN (ROW(1,2))",
			sqlB: "SELECT (a,b) IN (ROW(3,4), ROW(5,6))",
		},
	}

	for _, tc := range pairs {
		t.Run(tc.name, func(t *testing.T) {
			gotA, nullA, errA := ComputeStatementDigestText(ctx, tc.sqlA, tc.sqlModeA, 1024)
			require.NoError(t, errA)
			require.False(t, nullA)

			gotB, nullB, errB := ComputeStatementDigestText(ctx, tc.sqlB, tc.sqlModeB, 1024)
			require.NoError(t, errB)
			require.False(t, nullB)

			require.Equal(t, gotA, gotB)
		})
	}
}

func TestComputeStatementDigestTextStructuralDistinction(t *testing.T) {
	ctx := context.Background()

	// Property 2: Statements that differ in SQL structure must produce
	// different digest text.
	pairs := []struct {
		name     string
		sqlA     string
		sqlB     string
		sqlModeA string
		sqlModeB string
	}{
		{
			name: "different tables",
			sqlA: "SELECT a FROM t1 WHERE id = 1",
			sqlB: "SELECT a FROM t2 WHERE id = 1",
		},
		{
			name: "different columns",
			sqlA: "SELECT a FROM t",
			sqlB: "SELECT b FROM t",
		},
		{
			name: "different projection arity",
			sqlA: "SELECT 1, 2",
			sqlB: "SELECT 1, 2, 3",
		},
		{
			name: "nested SELECT different projection arity",
			sqlA: "SELECT * FROM (SELECT 1, 2) AS dt",
			sqlB: "SELECT * FROM (SELECT 1, 2, 3) AS dt",
		},
		{
			name: "IN subquery different projection arity",
			sqlA: "SELECT * FROM t WHERE (a, b) IN (SELECT 1, 2 FROM t2)",
			sqlB: "SELECT * FROM t WHERE (a, b) IN (SELECT 1, 2, 3 FROM t2)",
		},
		{
			name: "IN subquery with leading CTE preserves projection arity",
			sqlA: "SELECT * FROM t WHERE (a, b) IN (WITH c AS (SELECT 1) SELECT 1, 2 FROM c)",
			sqlB: "SELECT * FROM t WHERE (a, b) IN (WITH c AS (SELECT 1) SELECT 1, 2, 3 FROM c)",
		},
		{
			name: "different explicit quoted SELECT aliases produce different digests",
			sqlA: "SELECT a AS 'foo' FROM t",
			sqlB: "SELECT a AS 'bar' FROM t",
		},
		{
			name: "different implicit quoted SELECT aliases produce different digests",
			sqlA: "SELECT a 'foo' FROM t",
			sqlB: "SELECT a 'bar' FROM t",
		},
		{
			name: "different implicit quoted aliases after string literal produce different digests",
			sqlA: "SELECT 'x' 'foo'",
			sqlB: "SELECT 'x' 'bar'",
		},
		{
			name: "binary operators after nonreserved column name value are preserved",
			sqlA: "SELECT value + 1 FROM t",
			sqlB: "SELECT value - 1 FROM t",
		},
		{
			name: "IN list preserves position of non-literal expression elements",
			sqlA: "SELECT a IN (1, 2 + 3, 4, 5)",
			sqlB: "SELECT a IN (1, 2, 3 + 4, 5)",
		},
		{
			name: "nested parenthesized subquery inside IN preserves projection arity",
			sqlA: "SELECT * FROM t WHERE (a, b) IN ((SELECT 1, 2 FROM t2))",
			sqlB: "SELECT * FROM t WHERE (a, b) IN ((SELECT 1, 2, 3 FROM t2))",
		},
		{
			name: "genuine string literal in WHERE is not treated as alias",
			sqlA: "SELECT a FROM t WHERE b = 'foo'",
			sqlB: "SELECT a FROM t WHERE b = 'bar' AND c = 1",
		},
		{
			name: "function call different argument arity",
			sqlA: "SELECT CONCAT('a', 'b')",
			sqlB: "SELECT CONCAT('a', 'b', 'c')",
		},
		{
			name: "SELECT ALL binary subtraction preserved",
			sqlA: "SELECT ALL a - 1 FROM t",
			sqlB: "SELECT ALL a + 1 FROM t",
		},
		{
			name: "single row VALUES vs multi-row VALUES",
			sqlA: "INSERT INTO t VALUES (1)",
			sqlB: "INSERT INTO t VALUES (1), (2)",
		},
		{
			name: "binary subtraction vs addition",
			sqlA: "SELECT a - 1 FROM t",
			sqlB: "SELECT a + 1 FROM t",
		},
		{
			name: "TRUE vs FALSE preserved",
			sqlA: "SELECT TRUE",
			sqlB: "SELECT FALSE",
		},
		{
			name: "IS NULL vs IS NOT NULL",
			sqlA: "SELECT a IS NULL FROM t",
			sqlB: "SELECT a IS NOT NULL FROM t",
		},
		{
			name: "DDL NULL vs NOT NULL column attribute",
			sqlA: "CREATE TABLE t (a INT NULL)",
			sqlB: "CREATE TABLE t (a INT NOT NULL)",
		},
		{
			name: "optimizer hint vs no hint",
			sqlA: "SELECT /*+ MAX_EXECUTION_TIME(1000) */ 1",
			sqlB: "SELECT 1",
		},
		{
			name: "different operators",
			sqlA: "SELECT a <= 1 FROM t",
			sqlB: "SELECT a >= 1 FROM t",
		},
		{
			name:     "ANSI_QUOTES changes string literal into identifier",
			sqlA:     `SELECT "ColA" FROM t`,
			sqlModeA: "",
			sqlB:     `SELECT "ColA" FROM t`,
			sqlModeB: "ANSI_QUOTES",
		},
		{
			name: "implicit RETURNING alias identity",
			sqlA: "DELETE FROM t RETURNING a 'foo'",
			sqlB: "DELETE FROM t RETURNING a 'bar'",
		},
		{
			name: "preserve expression position between literal runs",
			sqlA: "SELECT a IN (1, 2, b, 3, 4, 5)",
			sqlB: "SELECT a IN (1, 2, 3, b, 4, 5)",
		},
		{
			name: "parentheses do not hide a computed element",
			sqlA: "INSERT INTO t VALUES (((1) + 2)), ((3))",
			sqlB: "INSERT INTO t VALUES ((1)), ((3))",
		},
		{
			name: "preserve position of computed VALUES row",
			sqlA: "INSERT INTO t VALUES (1),(2),(a),(3),(4),(5)",
			sqlB: "INSERT INTO t VALUES (1),(2),(3),(a),(4),(5)",
		},
		{
			name: "wrapped user variable is not a literal",
			sqlA: "SELECT a IN (((@x)), 1)",
			sqlB: "SELECT a IN (((3)), 1)",
		},
		{
			name: "boolean and bitwise expressions are not literal lists",
			sqlA: "SELECT a IN ((TRUE), 1), b IN ((~1), 2)",
			sqlB: "SELECT a IN ((2), 1), b IN ((1), 2)",
		},
		{
			name: "derived VALUES column count",
			sqlA: "SELECT * FROM (VALUES ROW(1,2)) AS v",
			sqlB: "SELECT * FROM (VALUES ROW(1,2,3)) AS v",
		},
		{
			name: "repeated VALUES column count",
			sqlA: "INSERT INTO t VALUES (1,2),(3,4)",
			sqlB: "INSERT INTO t VALUES (1,2,3),(4,5,6)",
		},
		{
			name: "mixed VALUES row widths",
			sqlA: "VALUES ROW(1,2), ROW(3,4,5)",
			sqlB: "VALUES ROW(1,2), ROW(3,4)",
		},
		{
			name: "DATE calls in IN list",
			sqlA: "SELECT a IN (DATE('2022-01-01'), DATE('2022-01-02'))",
			sqlB: "SELECT a IN (DATE('2022-01-01'))",
		},
		{
			name: "TIME calls in VALUES rows",
			sqlA: "INSERT INTO t VALUES (TIME('12:00:00')), (TIME('13:00:00'))",
			sqlB: "INSERT INTO t VALUES (TIME('12:00:00')), (TIME('13:00:00')), (TIME('14:00:00'))",
		},
		{
			name: "typed literal vs function",
			sqlA: "SELECT a IN (TIMESTAMP '2022-01-01 12:00:00', 1)",
			sqlB: "SELECT a IN (TIMESTAMP('2022-01-01 12:00:00'), 1)",
		},
		{
			name: "sign on parenthesized expression",
			sqlA: "SELECT -(1+2)",
			sqlB: "SELECT +(1+2)",
		},
		{
			name: "sign on parenthesized column",
			sqlA: "SELECT -((a)) FROM t",
			sqlB: "SELECT +((a)) FROM t",
		},
		{
			name: "sign on function",
			sqlA: "SELECT -(abs(1))",
			sqlB: "SELECT +(abs(1))",
		},
		{
			name: "binary sign before parentheses",
			sqlA: "SELECT a - ((1)) FROM t",
			sqlB: "SELECT a + ((1)) FROM t",
		},
		{
			name: "INSERT statement hint",
			sqlA: "INSERT /*+ NO_INDEX(t) */ INTO t VALUES (1)",
			sqlB: "INSERT INTO t VALUES (1)",
		},
		{
			name: "REPLACE statement hint",
			sqlA: "REPLACE /*+ NO_INDEX(t) */ INTO t VALUES (1)",
			sqlB: "REPLACE INTO t VALUES (1)",
		},
		{
			name: "UPDATE statement hint",
			sqlA: "UPDATE /*+ NO_INDEX(t) */ t SET a=1",
			sqlB: "UPDATE t SET a=1",
		},
		{
			name: "DELETE statement hint",
			sqlA: "DELETE /*+ NO_INDEX(t) */ FROM t",
			sqlB: "DELETE FROM t",
		},
		{
			name: "WITH statement hint",
			sqlA: "WITH v AS (SELECT /*+ NO_INDEX(t) */ 1) SELECT * FROM v",
			sqlB: "WITH v AS (SELECT 1) SELECT * FROM v",
		},
		{
			name: "binary list with expressions",
			sqlA: "SELECT a IN (_binary 'a', b, _binary X'62')",
			sqlB: "SELECT a IN (_binary 'a', _binary X'62', b)",
		},
		{
			name: "binary row width",
			sqlA: "VALUES ROW(_binary 'a', _binary X'62')",
			sqlB: "VALUES ROW(_binary 'a')",
		},
		{
			name: "non-numeric binary hex sign",
			sqlA: "SELECT -_binary X'61'",
			sqlB: "SELECT _binary X'61'",
		},
		{
			name: "distinct user hosts",
			sqlA: "DROP USER 'alice'@'host1'",
			sqlB: "DROP USER 'alice'@'host2'",
		},
		{
			name: "sequence option kind",
			sqlA: "CREATE SEQUENCE s MINVALUE -1",
			sqlB: "CREATE SEQUENCE s MAXVALUE -1",
		},
		{
			name: "collation names",
			sqlA: "SELECT 'a' COLLATE 'utf8mb4_bin' = 'A'",
			sqlB: "SELECT 'a' COLLATE 'utf8mb4_general_ci' = 'A'",
		},
		{
			name: "literal row width in IN",
			sqlA: "SELECT (a,b) IN ((1,2),(3,4))",
			sqlB: "SELECT (a,b) IN ((1,2,3),(4,5,6))",
		},
		{
			name: "inconsistent row width in IN",
			sqlA: "SELECT (a,b) IN ((1,2),(3,4))",
			sqlB: "SELECT (a,b) IN ((1,2),(3,4,5))",
		},
		{
			name: "scalar among rows in IN",
			sqlA: "SELECT (a,b) IN ((1,2),3)",
			sqlB: "SELECT (a,b) IN ((1,2),(3,4))",
		},
		{
			name: "computed row position in IN",
			sqlA: "SELECT (a,b) IN ((1,2),(3,c),(4,5),(6,7))",
			sqlB: "SELECT (a,b) IN ((1,2),(3,4),(5,c),(6,7))",
		},
		{
			name: "computed column position in IN",
			sqlA: "SELECT (a,b) IN ((1,2),(3+4,5))",
			sqlB: "SELECT (a,b) IN ((1,2),(3,4+5))",
		},
		{
			name: "nested row width in IN",
			sqlA: "SELECT (a,b) IN (((1,2),3))",
			sqlB: "SELECT (a,b) IN (((1,2,3),4))",
		},
		{
			name: "tuple in VALUES column",
			sqlA: "INSERT INTO t VALUES ((1,2)), ((3,4))",
			sqlB: "INSERT INTO t VALUES ((1,2,3)), ((4,5,6))",
		},
	}

	for _, tc := range pairs {
		t.Run(tc.name, func(t *testing.T) {
			gotA, nullA, errA := ComputeStatementDigestText(ctx, tc.sqlA, tc.sqlModeA, 1024)
			require.NoError(t, errA)
			require.False(t, nullA)

			gotB, nullB, errB := ComputeStatementDigestText(ctx, tc.sqlB, tc.sqlModeB, 1024)
			require.NoError(t, errB)
			require.False(t, nullB)

			require.NotEqual(t, gotA, gotB)
		})
	}
}

func TestComputeStatementDigestTextFormattingAndOperators(t *testing.T) {
	ctx := context.Background()

	cases := []struct {
		name    string
		sql     string
		sqlMode string
		want    string
	}{
		{
			name: "basic select",
			sql:  "SELECT 1",
			want: "SELECT ?",
		},
		{
			name: "backtick escaping in identifier",
			sql:  "SELECT `a``b` FROM t",
			want: "SELECT `a``b` FROM `t`",
		},
		{
			name: "quoted question mark literal is allowed",
			sql:  "SELECT '?'",
			want: "SELECT ?",
		},
		{
			name: "binary subtraction preserved",
			sql:  "SELECT a - 1 FROM t",
			want: "SELECT `a` - ? FROM `t`",
		},
		{
			name: "executable comment unfolded by parser",
			sql:  "SELECT /*!50001 DISTINCT */ a FROM t",
			want: "SELECT DISTINCT `a` FROM `t`",
		},
		{
			name: "comparison and logical operators",
			sql:  "SELECT a != 1, b <=> 2, c << 1, d >> 1, 1 && 0, 1 || 0, j->'$.a', j->>'$.b' FROM t",
			want: "SELECT `a` != ? , `b` <=> ? , `c` << ? , `d` >> ? , ? AND ? , ? OR ? , `j` -> ? , `j` ->> ? FROM `t`",
		},
		{
			name:    "PIPES_AS_CONCAT operator",
			sql:     "SELECT 'a' || 'b'",
			sqlMode: "PIPES_AS_CONCAT",
			want:    "SELECT ? || ?",
		},
		{
			name: "assignment and ON DELETE SET NULL",
			sql:  "CREATE TABLE child (id INT, p INT, FOREIGN KEY (p) REFERENCES parent(id) ON DELETE SET NULL)",
			want: "CREATE TABLE `child` ( `id` INT , `p` INT , FOREIGN KEY ( `p` ) REFERENCES `parent` ( `id` ) ON DELETE SET NULL )",
		},
		{
			name: "SET user variable assignment",
			sql:  "SET @a := 1",
			want: "SET @? := ?",
		},
		{
			name: "DO assignment followed by a literal IN list",
			sql:  "DO @label := '?', @label IN ('one', 'two')",
			want: "DO @? := ? , @? IN (...)",
		},
		{
			name: "empty optimizer hint",
			sql:  "SELECT /*+ */ 1",
			want: "SELECT /*+ */ ?",
		},
		{
			name: "optimizer hint signed numeric arguments",
			sql:  "SELECT /*+ MAX_EXECUTION_TIME(+10) SET_VAR(sort_buffer_size=-16M) H(-1.5, +2e3) */ 1",
			want: "SELECT /*+ MAX_EXECUTION_TIME ( ? ) SET_VAR ( `sort_buffer_size` = ? ) H ( ? , ? ) */ ?",
		},
		{
			name: "optimizer hint binary operators and nonnumeric operands",
			sql:  "SELECT /*+ H(1+2, n-3, -'abc', +n) */ 1",
			want: "SELECT /*+ H ( ? + ? , `n` - ? , - ? , + `n` ) */ ?",
		},
		{
			name: "optimizer hint ends with a sign",
			sql:  "SELECT /*+ SET_VAR(query_max_workers=+ */ 1",
			want: "SELECT /*+ SET_VAR ( `query_max_workers` = + */ ?",
		},
		{
			name: "unscoped and scoped system variables",
			sql:  "SELECT @@max_digest_length, @@GLOBAL.max_digest_length",
			want: "SELECT @@`max_digest_length` , @@GLOBAL . `max_digest_length`",
		},
		{
			name: "compound DDL keeps its column attributes",
			sql:  "BEGIN SELECT 1; ALTER TABLE t ADD COLUMN a INT NOT NULL; END",
			want: "BEGIN SELECT ? ; ALTER TABLE `t` ADD COLUMN `a` INT NOT NULL ; END",
		},
		{
			name: "null roles within one block",
			sql:  "BEGIN CREATE TABLE t (a INT NULL DEFAULT NULL); SELECT NULL IS NOT NULL; END; /* tail */",
			want: "BEGIN CREATE TABLE `t` ( `a` INT NULL DEFAULT ? ) ; SELECT ? IS NOT NULL ; END",
		},
		{
			name: "date literal",
			sql:  "SELECT DATE '2022-01-01'",
			want: "SELECT DATE ?",
		},
		{
			name: "same spelling in distinct roles",
			sql:  "SELECT SQL_NO_CACHE -1, offset - 1 FROM t AS `sql_no_cache` LIMIT 2 OFFSET 1",
			want: "SELECT SQL_NO_CACHE ? , `offset` - ? FROM `t` AS `sql_no_cache` LIMIT ? OFFSET ?",
		},
		{
			name: "numeric literal and binary sign in returning",
			sql:  "DELETE FROM t RETURNING -1, a - -2 'v'",
			want: "DELETE FROM `t` RETURNING ? , `a` - ? `v`",
		},
		{
			name: "wrapped literals in IN keep adjacent expressions intact",
			sql:  "SELECT a IN (((-1)), (('x')), (NULL)), ((2)), f((3)) FROM t",
			want: "SELECT `a` IN (...) , ( ( ? ) ) , `f` ( ( ? ) ) FROM `t`",
		},
		{
			name: "typed literal and same spelled string alias in executable comment",
			sql:  "SELECT /*!50000 TIMESTAMP '2022-01-01 00:00:00' 'timestamp' */",
			want: "SELECT TIMESTAMP ? `timestamp`",
		},
		{
			name: "signs on identifiers are retained",
			sql:  "SELECT -offset, +m FROM t",
			want: "SELECT - `offset` , + `m` FROM `t`",
		},
		{
			name:    "column nullability in high not mode",
			sqlMode: "HIGH_NOT_PRECEDENCE",
			sql:     "BEGIN ALTER TABLE t ADD COLUMN a INT NOT NULL; SELECT NULL IS NOT NULL; END",
			want:    "BEGIN ALTER TABLE `t` ADD COLUMN `a` INT NOT NULL ; SELECT ? IS NOT NULL ; END",
		},
		{
			name: "explicit VALUES width",
			sql:  "VALUES ROW(1,2,3),ROW(4,5,6)",
			want: "VALUES ROW ( ? , ? , ? ) , ...",
		},
		{
			name: "unary parentheses retained",
			sql:  "SELECT -((1)), a - (+2), -('abc') FROM t",
			want: "SELECT ( ( ? ) ) , `a` - ( ? ) , - ( ? ) FROM `t`",
		},
		{
			name: "primary key constraint",
			sql:  "CREATE TABLE t (a INT PRIMARY KEY)",
			want: "CREATE TABLE `t` ( `a` INT PRIMARY KEY )",
		},
		{
			name: "escaped role name",
			sql:  "CREATE ROLE 'a`b'",
			want: "CREATE ROLE `a``b`",
		},
		{
			name: "name and password",
			sql:  "CREATE USER 'alice' IDENTIFIED BY 'alice'",
			want: "CREATE USER `alice` IDENTIFIED BY ?",
		},
		{
			name: "iceberg option names and values",
			sql:  "CREATE ICEBERG CATALOG c WITH ('uri'='hidden')",
			want: "CREATE ICEBERG CATALOG `c` WITH ( `uri` = ? )",
		},
		{
			name: "sequence signs with explicit range",
			sql:  "CREATE SEQUENCE s MINVALUE -10 MAXVALUE 10 START WITH -1",
			want: "CREATE SEQUENCE `s` MINVALUE ? MAXVALUE ? START WITH ?",
		},
		{
			name: "quoted collation between values",
			sql:  "SELECT 'a' COLLATE 'utf8mb4_bin' = 'A'",
			want: "SELECT ? COLLATE `utf8mb4_bin` = ?",
		},
		{
			name: "binary operator and collation name",
			sql:  "SELECT BINARY 'a', 'b' COLLATE binary",
			want: "SELECT BINARY ? , ? COLLATE `binary`",
		},
		{
			name: "literal row list and scalar list",
			sql:  "SELECT (a,b) IN ((1,2),(3,4)), c IN (5,6) FROM t",
			want: "SELECT ( `a` , `b` ) IN ( ( ? , ? ) , ... ) , `c` IN (...) FROM `t`",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got, isNull, err := ComputeStatementDigestText(ctx, tc.sql, tc.sqlMode, 1024)
			require.NoError(t, err)
			require.False(t, isNull)
			require.Equal(t, tc.want, got)
		})
	}
}

func TestComputeStatementDigestTextNameAndSequenceOptions(t *testing.T) {
	digest := func(t *testing.T, sql string) string {
		t.Helper()
		got, isNull, err := ComputeStatementDigestText(t.Context(), sql, "", 1024)
		require.NoError(t, err, sql)
		require.False(t, isNull)
		return got
	}

	for _, tc := range []struct{ prefix, name, suffix string }{
		{"CREATE ROLE ", "alice", ""},
		{"SET ROLE ", "lag", ""},
		{"CREATE ROLE ", "graph", ""},
		{"CREATE ROLE ", "flush", ""},
		{"SELECT * FROM t FOR ICEBERG REF ", "branch_a", ""},
		{"SELECT * FROM t FOR ICEBERG REF ", "graph", ""},
		{"SELECT * FROM t FOR ICEBERG REF ", "flush", ""},
		{"SHOW ICEBERG TABLES IN NAMESPACE ", "sales", ""},
		{"DROP USER ", "alice", ""},
		{"SELECT 'a' COLLATE ", "utf8mb4_bin", " = 'A'"},
		{"SET NAMES utf8mb4 COLLATE ", "utf8mb4_bin", ""},
		{"CREATE TABLE t (a INT) COLLATE=", "utf8mb4_bin", ""},
		{"SELECT 'a' COLLATE ", "binary", ""},
		{"CREATE TABLE t (a INT) COLLATE=", "binary", ""},
		{"CREATE TABLE t (a INT) COLLATE=", "graph", ""},
		{"ALTER TABLE t CONVERT TO CHARACTER SET utf8mb4 COLLATE ", "binary", ""},
		{"CREATE ACCOUNT a ADMIN_NAME ", "alice", " IDENTIFIED BY 'secret'"},
		{"RESTORE CLUSTER {SNAPSHOT = ", "snap_a", "}"},
		{"SELECT * FROM t {SNAPSHOT = ", "snap_a", "}"},
		{"CREATE ICEBERG CATALOG c WITH (", "uri", "='hidden')"},
		{"CREATE MONGODB CONNECTION c WITH (", "hosts", "='hidden')"},
		{"CREATE EXTERNAL TABLE t (a INT) ENGINE = DATASTREAM WITH (", "server", "='hidden')"},
	} {
		t.Run(tc.prefix+tc.name, func(t *testing.T) {
			normalized := func(name string) string { return digest(t, tc.prefix+name+tc.suffix) }
			quoted := normalized("'" + tc.name + "'")
			require.NotEqual(t, quoted, normalized("'bob'"))
			require.Equal(t, quoted, normalized("`"+tc.name+"`"))
			require.Equal(t, quoted, normalized(tc.name))
		})
	}

	const taskID = "550e8400-e29b-41d4-a716-446655440000"
	for _, prefix := range []string{
		"SHOW CCPR SUBSCRIPTION", "DROP CCPR SUBSCRIPTION", "DROP CCPR SUBSCRIPTION IF EXISTS",
		"PAUSE CCPR SUBSCRIPTION", "RESUME CCPR SUBSCRIPTION",
	} {
		t.Run(prefix, func(t *testing.T) {
			got := digest(t, prefix+" '"+taskID+"'")
			require.Equal(t, prefix+" `"+taskID+"`", got)
			require.NotEqual(t, got, digest(t, prefix+" '550e8400-e29b-41d4-a716-446655440001'"))
		})
	}
	require.Equal(t, "SHOW CCPR SUBSCRIPTIONS", digest(t, "SHOW CCPR SUBSCRIPTIONS"))
	require.Equal(t, "SELECT ?", digest(t, "SELECT '"+taskID+"'"))

	for _, statement := range []string{"CREATE SEQUENCE s ", "ALTER SEQUENCE s "} {
		for _, option := range []string{"INCREMENT BY", "INCREMENT", "MINVALUE", "MAXVALUE", "START WITH", "START"} {
			prefix := statement + option
			t.Run(prefix, func(t *testing.T) {
				require.Equal(t, digest(t, prefix+" 1"), digest(t, prefix+" -10"))
			})
		}
	}
}

func TestComputeStatementDigestTextOrdinals(t *testing.T) {
	digest := func(t *testing.T, sql string, limit int) string {
		t.Helper()
		got, isNull, err := ComputeStatementDigestText(t.Context(), sql, "", limit)
		require.NoError(t, err, sql)
		require.False(t, isNull)
		return got
	}

	for _, tc := range []struct{ sql, want string }{
		{"SELECT f(a).1 FROM t", "SELECT `f` ( `a` ) . 1 FROM `t`"},
		{"SELECT f(a). 2 FROM t", "SELECT `f` ( `a` ) . 2 FROM `t`"},
		{"SELECT f(1).001, f(2). /* comment */ 002, .3, 4", "SELECT `f` ( ? ) . 1 , `f` ( ? ) . 2 , ? , ?"},
		{"SELECT f(a).000, f(a). 0", "SELECT `f` ( `a` ) . 0 , `f` ( `a` ) . 0"},
		{"SELECT f(1).1 IN (2,3), f(2).2+4", "SELECT `f` ( ? ) . 1 IN (...) , `f` ( ? ) . 2 + ?"},
		{"SELECT f(a).c, f(a).* FROM t", "SELECT `f` ( `a` ) . `c` , `f` ( `a` ) . * FROM `t`"},
		{"SELECT a,b FROM t ORDER BY 1", "SELECT `a` , `b` FROM `t` ORDER BY 1"},
		{"SELECT a,b FROM t ORDER BY 2", "SELECT `a` , `b` FROM `t` ORDER BY 2"},
		{"PERFORM SELECT a,b FROM t ORDER BY 1 LIMIT 1", "PERFORM SELECT `a` , `b` FROM `t` ORDER BY 1 LIMIT ?"},
		{"PERFORM SELECT a,b FROM t ORDER BY 2 LIMIT 1", "PERFORM SELECT `a` , `b` FROM `t` ORDER BY 2 LIMIT ?"},
		{"PERFORM WITH c AS (SELECT 1,2) SELECT * FROM c ORDER BY 2 DESC,1 LIMIT 3",
			"PERFORM WITH `c` AS ( SELECT ? , ? ) SELECT * FROM `c` ORDER BY 2 DESC , 1 LIMIT ?"},
		{"PERFORM SELECT 1,2 ORDER BY (1), +2, 1+2, 1.5 LIMIT 2", "PERFORM SELECT ? , ? ORDER BY ( ? ) , ? , ? + ? , ? LIMIT ?"},
		{"SELECT 1,2 ORDER BY 02 DESC, 1 ASC LIMIT 2", "SELECT ? , ? ORDER BY 2 DESC , 1 ASC LIMIT ?"},
		{"SELECT 1 ORDER BY (1), +1, -1, 1+2, 1.0, '1'", "SELECT ? ORDER BY ( ? ) , ? , ? , ? + ? , ? , ?"},
		{"SELECT 1,2 UNION SELECT 3,4 ORDER BY 2", "SELECT ? , ? UNION SELECT ? , ? ORDER BY 2"},
		{"SELECT (SELECT 1 ORDER BY 1) ORDER BY 1", "SELECT ( SELECT ? ORDER BY 1 ) ORDER BY 1"},
		{"VALUES ROW(1,2) ORDER BY 2", "VALUES ROW ( ? , ? ) ORDER BY 2"},
		{"SELECT 1,2 GROUP BY 01, (+2), +(1), -2, 1+2, 1.0", "SELECT ? , ? GROUP BY 1 , ( 2 ) , ( 1 ) , ? , ? + ? , ?"},
		{"SELECT 1,2 GROUP BY GROUPING SETS ((1),(2))", "SELECT ? , ? GROUP BY GROUPING SETS ( ( 1 ) , ( 2 ) )"},
		{"SELECT group_concat(a,b ORDER BY 2) FROM t", "SELECT GROUP_CONCAT ( `a` , `b` ORDER BY 2 ) FROM `t`"},
		{"SELECT sum(1) OVER (ORDER BY 2) ORDER BY 1", "SELECT SUM ( ? ) OVER ( ORDER BY ? ) ORDER BY 1"},
		{"SELECT percentile_cont(0.5) WITHIN GROUP (ORDER BY 1)", "SELECT PERCENTILE_CONT ( ? ) WITHIN GROUP ( ORDER BY ? )"},
		{"UPDATE t SET a=1 ORDER BY 2 LIMIT 1", "UPDATE `t` SET `a` = ? ORDER BY ? LIMIT ?"},
		{"DELETE FROM t ORDER BY 1 LIMIT 1", "DELETE FROM `t` ORDER BY ? LIMIT ?"},
	} {
		t.Run(tc.sql, func(t *testing.T) {
			require.Equal(t, tc.want, digest(t, tc.sql, 1024))
		})
	}

	t.Run("selector spelling and truncation", func(t *testing.T) {
		for _, limit := range []int{len("SELECT `f` ( `a` ) ."), 1024} {
			require.Equal(t, digest(t, "SELECT f(a).1 FROM t", limit), digest(t, "SELECT f(a). 1 FROM t", limit))
		}
	})
}

func TestComputeStatementDigestTextLimitsAndErrors(t *testing.T) {
	ctx := context.Background()

	// max_digest_length == 0 returns NULL
	got, isNull, err := ComputeStatementDigestText(ctx, "SELECT 1", "", 0)
	require.NoError(t, err)
	require.True(t, isNull)
	require.Empty(t, got)

	// Truncation appends ellipsis and stays bounded
	longSQL := "SELECT " + strings.Repeat("col_name, ", 40) + "last_col FROM my_table WHERE id = 1"
	trunc, isNull, err := ComputeStatementDigestText(ctx, longSQL, "", 32)
	require.NoError(t, err)
	require.False(t, isNull)
	require.True(t, strings.HasSuffix(trunc, "..."))
	require.LessOrEqual(t, len(trunc), 32+len(" ..."))

	// Tiny max_digest_length smaller than first token emits "..."
	tiny, isNull, err := ComputeStatementDigestText(ctx, "SELECT 1", "", 2)
	require.NoError(t, err)
	require.False(t, isNull)
	require.Equal(t, "...", tiny)

	t.Run("user host quoting keeps the same truncation boundary", func(t *testing.T) {
		const prefix = "DROP USER `alice` @"
		for _, sql := range []string{"DROP USER 'alice'@'host1'", "DROP USER alice@host1", "DROP USER `alice`@`host1`"} {
			got, isNull, err := ComputeStatementDigestText(ctx, sql, "", len(prefix))
			require.NoError(t, err)
			require.False(t, isNull)
			require.Equal(t, prefix+" ...", got, sql)
		}
	})

	// Invalid statements must fail with parse error
	invalidCases := []struct {
		name string
		sql  string
	}{
		{"empty string", ""},
		{"whitespace only", "   "},
		{"comment only", "/* comment */"},
		{"bare semicolon", ";"},
		{"multiple semicolons", "SELECT 1;;"},
		{"leading semicolon", ";SELECT 1"},
		{"leading compound delimiter", ";BEGIN SELECT 1; END"},
		{"leading compound delimiter before a trailing delimiter", "/* head */ ; BEGIN SELECT 1; END; -- tail"},
		{"multi-statement", "SELECT 1; SELECT 2"},
		{"compound statement with extra trailing semicolon", "BEGIN SELECT 1; END;;"},
		{"syntax error", "SELECT FROM"},
		{"parameter marker", "SELECT ?"},
		{"parameter marker in WHERE", "SELECT * FROM t WHERE a = ?"},
		{"parameter marker in DO assignment", "DO @label := ?"},
	}

	for _, tc := range invalidCases {
		t.Run(tc.name, func(t *testing.T) {
			_, _, err := ComputeStatementDigestText(ctx, tc.sql, "", 1024)
			require.Error(t, err)
		})
	}
}

func TestComputeStatementDigestTextParseLimits(t *testing.T) {
	ctx := WithParseLimits(t.Context(), ParseLimits{Input: 128, Tokens: 2, Work: 256})
	_, _, err := ComputeStatementDigestText(ctx, "SELECT offset FROM t", "", 1024)
	require.ErrorIs(t, err, ErrParseLimit)

	// The parser still validates input even with digest output disabled.
	for _, sql := range []string{";BEGIN SELECT 1; END", "SELECT a IN (1, ?)"} {
		_, _, err := ComputeStatementDigestText(t.Context(), sql, "", 0)
		require.Error(t, err, sql)
	}
}
