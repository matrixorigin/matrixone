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

package embed

import (
	"context"
	"database/sql"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestCorrelatedExistsGuardedCast(t *testing.T) {
	withCastWarningConn(t, func(ctx context.Context, _ ServiceOperator, _ string, conn *sql.Conn, wire *castWarningWireConn) {
		exec := func(t *testing.T, query string) {
			t.Helper()
			_, err := conn.ExecContext(ctx, query)
			require.NoError(t, err, query)
		}

		queryErr := func(query string) error {
			rows, err := conn.QueryContext(ctx, query)
			if err != nil {
				return err
			}
			defer rows.Close()
			for rows.Next() {
			}
			return rows.Err()
		}

		exec(t, "SET SESSION sql_mode = 'ONLY_FULL_GROUP_BY'")

		// Issue #36498: range-correlated EXISTS/NOT EXISTS must not evaluate CAST on excluded rows.
		t.Run("RangeCorrelation36498", func(t *testing.T) {
			exec(t, "CREATE TABLE o_rng (k INT)")
			exec(t, "CREATE TABLE i_rng (k INT, v VARCHAR(16))")
			exec(t, "INSERT INTO o_rng VALUES (2)")
			exec(t, "INSERT INTO i_rng VALUES (1, '1'), (2, 'bad')")

			require.Equal(t, []bool{true}, queryExistsColumn[bool](t, ctx, conn,
				"SELECT EXISTS (SELECT 1 FROM i_rng WHERE i_rng.k < o_rng.k AND CAST(i_rng.v AS SIGNED) > 0) FROM o_rng"))
			require.Equal(t, []bool{true}, queryExistsColumn[bool](t, ctx, conn,
				"SELECT EXISTS (SELECT 1 FROM i_rng WHERE CAST(i_rng.v AS SIGNED) > 0 AND i_rng.k < o_rng.k) FROM o_rng"))
			require.Equal(t, []bool{false}, queryExistsColumn[bool](t, ctx, conn,
				"SELECT NOT EXISTS (SELECT 1 FROM i_rng WHERE i_rng.k < o_rng.k AND CAST(i_rng.v AS SIGNED) > 0) FROM o_rng"))
			require.Equal(t, []bool{false}, queryExistsColumn[bool](t, ctx, conn,
				"SELECT NOT EXISTS (SELECT 1 FROM i_rng WHERE CAST(i_rng.v AS SIGNED) > 0 AND i_rng.k < o_rng.k) FROM o_rng"))
			require.Equal(t, []sql.NullInt64{{Int64: 2, Valid: true}}, queryExistsColumn[sql.NullInt64](t, ctx, conn,
				"SELECT o_rng.k FROM o_rng WHERE EXISTS (SELECT 1 FROM i_rng WHERE i_rng.k < o_rng.k AND CAST(i_rng.v AS SIGNED) > 0)"))
			require.Equal(t, []sql.NullInt64{{Int64: 2, Valid: true}}, queryExistsColumn[sql.NullInt64](t, ctx, conn,
				"SELECT o_rng.k FROM o_rng WHERE EXISTS (SELECT 1 FROM i_rng WHERE CAST(i_rng.v AS SIGNED) > 0 AND i_rng.k < o_rng.k)"))
			require.Empty(t, queryExistsColumn[sql.NullInt64](t, ctx, conn,
				"SELECT o_rng.k FROM o_rng WHERE NOT EXISTS (SELECT 1 FROM i_rng WHERE i_rng.k < o_rng.k AND CAST(i_rng.v AS SIGNED) > 0)"))

			// Matched invalid row (o.k = 3 matches i.k = 2 < 3 with v = 'bad') must raise 20203.
			exec(t, "INSERT INTO o_rng VALUES (3)")
			err := queryErr("SELECT EXISTS (SELECT 1 FROM i_rng WHERE i_rng.k < o_rng.k AND CAST(i_rng.v AS SIGNED) > 0) FROM o_rng")
			require.Error(t, err)
			require.Contains(t, err.Error(), "cast to int")
		})

		// Issue #36594: equality-correlated EXISTS/NOT EXISTS must not evaluate CAST on unmatched keys.
		t.Run("EqualityCorrelation36594", func(t *testing.T) {
			exec(t, "CREATE TABLE o_eq (k INT)")
			exec(t, "CREATE TABLE i_eq (k INT, v VARCHAR(16))")
			exec(t, "INSERT INTO o_eq VALUES (2)")
			exec(t, "INSERT INTO i_eq VALUES (1, 'bad'), (2, '1')")

			for _, pred := range []string{
				"i_eq.k = o_eq.k AND CAST(i_eq.v AS SIGNED) > 0",
				"CAST(i_eq.v AS SIGNED) > 0 AND i_eq.k = o_eq.k",
				"i_eq.k = o_eq.k AND CAST(i_eq.v AS UNSIGNED) > 0",
				"i_eq.k = o_eq.k AND CAST(i_eq.v AS DECIMAL(10, 2)) > 0",
			} {
				require.Equal(t, []bool{true}, queryExistsColumn[bool](t, ctx, conn,
					"SELECT EXISTS (SELECT 1 FROM i_eq WHERE "+pred+") FROM o_eq"), pred)
				require.Equal(t, []bool{false}, queryExistsColumn[bool](t, ctx, conn,
					"SELECT NOT EXISTS (SELECT 1 FROM i_eq WHERE "+pred+") FROM o_eq"), pred)
				require.Equal(t, []sql.NullInt64{{Int64: 2, Valid: true}}, queryExistsColumn[sql.NullInt64](t, ctx, conn,
					"SELECT o_eq.k FROM o_eq WHERE EXISTS (SELECT 1 FROM i_eq WHERE "+pred+")"), pred)
				require.Empty(t, queryExistsColumn[sql.NullInt64](t, ctx, conn,
					"SELECT o_eq.k FROM o_eq WHERE NOT EXISTS (SELECT 1 FROM i_eq WHERE "+pred+")"), pred)
			}

			// NULL keys, duplicates, and unmatched keys with invalid strings.
			exec(t, "INSERT INTO o_eq VALUES (NULL), (2), (9)")
			exec(t, "INSERT INTO i_eq VALUES (NULL, 'bad'), (5, '5x')")

			require.Equal(t, []bool{false, true, true, false}, queryExistsColumn[bool](t, ctx, conn,
				"SELECT EXISTS (SELECT 1 FROM i_eq WHERE i_eq.k = o_eq.k AND CAST(i_eq.v AS SIGNED) > 0) FROM o_eq ORDER BY o_eq.k"))
			require.EqualValues(t, 0, wire.LastWarningCount(t), "unmatched '5x' must not emit truncation warning")
			require.Empty(t, readShowWarnings(t, ctx, conn))

			require.Equal(t, []bool{true, false, false, true}, queryExistsColumn[bool](t, ctx, conn,
				"SELECT NOT EXISTS (SELECT 1 FROM i_eq WHERE CAST(i_eq.v AS SIGNED) > 0 AND i_eq.k = o_eq.k) FROM o_eq ORDER BY o_eq.k"))
			require.Equal(t, []sql.NullInt64{{Int64: 2, Valid: true}, {Int64: 2, Valid: true}}, queryExistsColumn[sql.NullInt64](t, ctx, conn,
				"SELECT o_eq.k FROM o_eq WHERE EXISTS (SELECT 1 FROM i_eq WHERE i_eq.k = o_eq.k AND CAST(i_eq.v AS SIGNED) > 0) ORDER BY o_eq.k"))
			require.Equal(t, []sql.NullInt64{{Valid: false}, {Int64: 9, Valid: true}}, queryExistsColumn[sql.NullInt64](t, ctx, conn,
				"SELECT o_eq.k FROM o_eq WHERE NOT EXISTS (SELECT 1 FROM i_eq WHERE i_eq.k = o_eq.k AND CAST(i_eq.v AS SIGNED) > 0) ORDER BY o_eq.k"))

			// Prepared statement execution.
			stmt, err := conn.PrepareContext(ctx,
				"SELECT o_eq.k FROM o_eq WHERE EXISTS (SELECT 1 FROM i_eq WHERE i_eq.k = o_eq.k AND CAST(i_eq.v AS SIGNED) > ?)")
			require.NoError(t, err)
			defer stmt.Close()
			rows, err := stmt.QueryContext(ctx, 0)
			require.NoError(t, err)
			defer rows.Close()
			var count int
			for rows.Next() {
				var k int64
				require.NoError(t, rows.Scan(&k))
				require.EqualValues(t, 2, k)
				count++
			}
			require.NoError(t, rows.Err())
			require.Equal(t, 2, count)

			// Matched invalid row (o.k = 1 matches i.k = 1 with v = 'bad') must still fail.
			exec(t, "INSERT INTO o_eq VALUES (1)")
			err = queryErr("SELECT EXISTS (SELECT 1 FROM i_eq WHERE i_eq.k = o_eq.k AND CAST(i_eq.v AS SIGNED) > 0) FROM o_eq")
			require.Error(t, err)
			require.Contains(t, err.Error(), "cast to int")
			err = queryErr("SELECT o_eq.k FROM o_eq WHERE EXISTS (SELECT 1 FROM i_eq WHERE i_eq.k = o_eq.k AND CAST(i_eq.v AS SIGNED) > 0)")
			require.Error(t, err)
			require.Contains(t, err.Error(), "cast to int")
		})

		t.Run("CheckedArithmetic", func(t *testing.T) {
			exec(t, "CREATE TABLE o_add (k INT NOT NULL)")
			exec(t, "CREATE TABLE i_add (k INT NOT NULL, v BIGINT NOT NULL, w BIGINT NOT NULL)")
			exec(t, "INSERT INTO o_add VALUES (1), (2)")
			exec(t, "INSERT INTO i_add VALUES (1, 1, 1), (99, 9223372036854775807, 1)")

			// Put the sum first to exercise predicate ordering before execution.
			const query = "SELECT EXISTS (SELECT 1 FROM i_add WHERE i_add.v + i_add.w > 0 AND i_add.k = o_add.k) FROM o_add ORDER BY o_add.k"
			require.Equal(t, []bool{true, false}, queryExistsColumn[bool](t, ctx, conn, query))
			exec(t, "INSERT INTO o_add VALUES (99)")
			require.ErrorContains(t, queryErr(query), "out of range")
		})

		t.Run("TimeConversion", func(t *testing.T) {
			exec(t, "CREATE TABLE o_time (k INT NOT NULL)")
			exec(t, "CREATE TABLE i_time (k INT NOT NULL, v BIGINT NOT NULL, t TIME NOT NULL)")
			exec(t, "INSERT INTO o_time VALUES (1), (2)")
			exec(t, "INSERT INTO i_time VALUES (1, 123456, '00:00:00'), (99, 9223372036854775807, '00:00:00')")

			const query = "SELECT EXISTS (SELECT 1 FROM i_time WHERE TIME(i_time.v) > i_time.t AND i_time.k = o_time.k) FROM o_time ORDER BY o_time.k"
			require.Equal(t, []bool{true, false}, queryExistsColumn[bool](t, ctx, conn, query))
			exec(t, "INSERT INTO o_time VALUES (99)")
			require.ErrorContains(t, queryErr(query), "out of range")
		})

		// Indexed LoopJoin MARK residual path (>32 outer rows) + empty tables.
		t.Run("IndexedMarkAndEmptyTables", func(t *testing.T) {
			exec(t, "CREATE TABLE o_big (id INT PRIMARY KEY, k INT)")
			exec(t, "CREATE TABLE i_big (k INT, v VARCHAR(16))")
			exec(t, "INSERT INTO o_big SELECT result, CASE WHEN result % 8 = 0 THEN NULL ELSE result END FROM generate_series(1, 64) g")
			exec(t, "INSERT INTO i_big VALUES (999, 'bad'), (NULL, 'bad'), (2, '10'), (4, '-5'), (6, '7')")

			got := queryExistsColumn[bool](t, ctx, conn,
				"SELECT EXISTS (SELECT 1 FROM i_big WHERE CAST(i_big.v AS SIGNED) > 0 AND i_big.k = o_big.k) FROM o_big ORDER BY o_big.id")
			require.Len(t, got, 64)
			for i, v := range got {
				id := i + 1
				require.Equal(t, id == 2 || id == 6, v, "id=%d", id)
			}

			// A repeated outer key shares the truth value, but each matching
			// conversion must contribute its own warning to the statement.
			exec(t, "INSERT INTO o_big SELECT result + 64, 71 FROM generate_series(1, 33) g")
			exec(t, "INSERT INTO i_big VALUES (71, '5tail'), (72, '9tail')")
			got = queryExistsColumn[bool](t, ctx, conn,
				"SELECT EXISTS (SELECT 1 FROM i_big WHERE i_big.k = o_big.k AND CAST(i_big.v AS SIGNED) > 0) FROM o_big WHERE id > 64")
			require.Len(t, got, 33)
			for _, found := range got {
				require.True(t, found)
			}
			require.EqualValues(t, 33, wire.LastWarningCount(t))

			// Empty outer table must not fail on inner invalid rows.
			exec(t, "CREATE TABLE o_empty (k INT)")
			require.Empty(t, queryExistsColumn[bool](t, ctx, conn,
				"SELECT EXISTS (SELECT 1 FROM i_big WHERE i_big.k = o_empty.k AND CAST(i_big.v AS SIGNED) > 0) FROM o_empty"))
			require.Empty(t, queryExistsColumn[sql.NullInt64](t, ctx, conn,
				"SELECT o_empty.k FROM o_empty WHERE EXISTS (SELECT 1 FROM i_big WHERE i_big.k < o_empty.k AND CAST(i_big.v AS SIGNED) > 0)"))

			// Small outer vs larger inner exercises RIGHT SEMI / RIGHT ANTI with residual CAST.
			exec(t, "CREATE TABLE o_small (k INT PRIMARY KEY)")
			exec(t, "CREATE TABLE i_large (id INT PRIMARY KEY, k INT, v VARCHAR(16))")
			exec(t, "INSERT INTO o_small VALUES (2), (999)")
			exec(t, "INSERT INTO i_large SELECT result, result, CASE WHEN result = 2 THEN '10' ELSE 'bad' END FROM generate_series(1, 500) g")
			require.Equal(t, []sql.NullInt64{{Int64: 2, Valid: true}}, queryExistsColumn[sql.NullInt64](t, ctx, conn,
				"SELECT o_small.k FROM o_small WHERE EXISTS (SELECT 1 FROM i_large WHERE i_large.k = o_small.k AND CAST(i_large.v AS SIGNED) > 0)"))
			require.Equal(t, []sql.NullInt64{{Int64: 999, Valid: true}}, queryExistsColumn[sql.NullInt64](t, ctx, conn,
				"SELECT o_small.k FROM o_small WHERE NOT EXISTS (SELECT 1 FROM i_large WHERE i_large.k = o_small.k AND CAST(i_large.v AS SIGNED) > 0)"))
		})
	})
}

func queryExistsColumn[T any](t *testing.T, ctx context.Context, conn *sql.Conn, query string) []T {
	t.Helper()
	rows, err := conn.QueryContext(ctx, query)
	require.NoError(t, err, query)
	defer rows.Close()
	var out []T
	for rows.Next() {
		var v T
		require.NoError(t, rows.Scan(&v))
		out = append(out, v)
	}
	require.NoError(t, rows.Err(), query)
	return out
}
