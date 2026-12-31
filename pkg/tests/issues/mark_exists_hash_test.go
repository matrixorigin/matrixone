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

package issues

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/go-sql-driver/mysql"
	"github.com/matrixorigin/matrixone/pkg/embed"
	"github.com/matrixorigin/matrixone/pkg/tests/testutils"
	"github.com/stretchr/testify/require"
)

func TestNullableExistsMarkKeepsHashEqualityAndBooleanResults(t *testing.T) {
	embed.RunBaseClusterTests(t, func(c embed.Cluster) {
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
		defer cancel()

		cn := testutils.RequireCN(t, c, 0)
		port := cn.GetServiceConfig().CN.Frontend.Port
		db := testutils.OpenMySQL(t, fmt.Sprintf("dump:111@tcp(127.0.0.1:%d)/", port))
		defer db.Close()

		const database = "nullable_exists_mark"
		execSQLMaybe(t, ctx, db, "drop database if exists "+database)
		defer func() {
			cleanupCtx, cleanupCancel := context.WithTimeout(context.Background(), 30*time.Second)
			defer cleanupCancel()
			execSQLMaybe(t, cleanupCtx, db, "drop database if exists "+database)
		}()
		testutils.RequireExec(t, ctx, db, "create database "+database)
		testutils.RequireExec(t, ctx, db, "use "+database)
		testutils.RequireExec(t, ctx, db, "create table probe (id int)")
		testutils.RequireExec(t, ctx, db, "create table build_a (id int)")
		testutils.RequireExec(t, ctx, db, "create table build_b (id int)")
		testutils.RequireExec(t, ctx, db, "create table invalid_hll (payload varchar(20))")
		testutils.RequireExec(t, ctx, db, "create table char_dnf_probe (id int primary key, shipmode char(10), shipinstruct char(25))")
		testutils.RequireExec(t, ctx, db, "create table char_dnf_build (id int primary key, kind int)")
		testutils.RequireExec(t, ctx, db, "insert into probe values (null), (1), (2), (3)")
		testutils.RequireExec(t, ctx, db, "insert into build_a values (null), (2)")
		testutils.RequireExec(t, ctx, db, "insert into build_b values (null), (3)")
		testutils.RequireExec(t, ctx, db, "insert into invalid_hll values ('bad')")
		testutils.RequireExec(t, ctx, db, `insert into char_dnf_probe values
			(1, 'AIR', 'DELIVER IN PERSON'), (2, 'AIR REG', 'DELIVER IN PERSON'),
			(3, 'SHIP', 'DELIVER IN PERSON'), (4, 'AIR', 'OTHER')`)
		testutils.RequireExec(t, ctx, db, "insert into char_dnf_build values (1, 1), (2, 2), (3, 3), (4, 1)")

		const query = `select p.id,
			exists(select 1 from build_a a where a.id = p.id) as in_a,
			exists(select 1 from build_b b where b.id = p.id) as in_b,
			exists(select 1 from build_a a where a.id = p.id) or
				exists(select 1 from build_b b where b.id = p.id) as in_either,
			not exists(select 1 from build_a a where a.id = p.id) as not_in_a
			from probe p order by p.id`
		planText := explainSQL(t, ctx, db, "explain "+query)
		require.Contains(t, planText, "Join Type: MARK")
		require.NotContains(t, planText, "IS TRUE",
			"existential equality must remain visible to hash MARK lowering:\n%s", planText)

		rows, err := db.QueryContext(ctx, query)
		require.NoError(t, err)
		defer rows.Close()
		var got []string
		for rows.Next() {
			var id sql.NullInt64
			var inA, inB, inEither, notInA bool
			require.NoError(t, rows.Scan(&id, &inA, &inB, &inEither, &notInA))
			idText := "NULL"
			if id.Valid {
				idText = fmt.Sprint(id.Int64)
			}
			got = append(got, fmt.Sprintf("%s:%t:%t:%t:%t", idText, inA, inB, inEither, notInA))
		}
		require.NoError(t, rows.Err())
		require.Equal(t, []string{
			"NULL:false:false:false:true",
			"1:false:false:false:true",
			"2:true:false:true:false",
			"3:false:true:true:true",
		}, got)

		readIDs := func(query string) []int64 {
			rows, queryErr := db.QueryContext(ctx, query)
			require.NoError(t, queryErr)
			defer rows.Close()
			var ids []int64
			for rows.Next() {
				var id int64
				require.NoError(t, rows.Scan(&id))
				ids = append(ids, id)
			}
			require.NoError(t, rows.Err())
			return ids
		}
		requireQueryError := func(query string) {
			rows, queryErr := db.QueryContext(ctx, query)
			if queryErr == nil {
				func() {
					defer rows.Close()
					for rows.Next() {
					}
					queryErr = rows.Err()
				}()
			}
			require.Error(t, queryErr)
		}

		const filteringOr = `select p.id from probe p where
			exists(select 1 from build_a a where a.id = p.id) or
			exists(select 1 from build_b b where b.id = p.id)
			order by p.id`
		orPlan := explainSQL(t, ctx, db, "explain "+filteringOr)
		require.Contains(t, orPlan, "Union All")
		require.Contains(t, orPlan, "SEMI")
		require.Equal(t, []int64{2, 3}, readIDs(filteringOr))
		require.Equal(t, readIDs(`select p.id from probe p where p.id in (
			select id from build_a union all select id from build_b) order by p.id`),
			readIDs(filteringOr))

		const dnfQuery = `select distinct p.id from probe p join build_a a on
			(a.id = p.id and p.id = 2) or (a.id = p.id and p.id = 3)
			order by p.id`
		require.Equal(t, readIDs(`select distinct p.id from probe p join build_a a
			on a.id = p.id and (p.id = 2 or p.id = 3) order by p.id`), readIDs(dnfQuery))

		const charDNFQuery = `select distinct p.id from char_dnf_probe p join char_dnf_build b on
			(b.id = p.id and p.shipmode in ('AIR', 'AIR REG') and p.shipinstruct = 'DELIVER IN PERSON' and b.kind = 1) or
			(b.id = p.id and p.shipmode in ('AIR', 'AIR REG') and p.shipinstruct = 'DELIVER IN PERSON' and b.kind = 2) or
			(b.id = p.id and p.shipmode in ('AIR', 'AIR REG') and p.shipinstruct = 'DELIVER IN PERSON' and b.kind = 3)
			order by p.id`
		charDNFPlan := explainSQL(t, ctx, db, "explain "+charDNFQuery)
		require.Contains(t, charDNFPlan, "Join Type: INNER   hashOnPK")
		require.Contains(t, charDNFPlan, "Join Cond: (b.id = p.id)")
		require.Equal(t, readIDs(`select p.id from char_dnf_probe p join char_dnf_build b
			on b.id = p.id and p.shipmode in ('AIR', 'AIR REG')
			and p.shipinstruct = 'DELIVER IN PERSON' and b.kind in (1, 2, 3) order by p.id`),
			readIDs(charDNFQuery))

		// Keep fallible predicates on the legacy plan shapes. These inputs make
		// the errors observable in the historical plans; the new hash-key and
		// UNION rewrites must neither suppress nor relocate them.
		const fallibleExists = `select p.id from probe p where p.id < 0 and exists (
			select 1 from invalid_hll h
			where hll_cardinality(cast(h.payload as varbinary)) = p.id)`
		fallibleExistsPlan := explainSQL(t, ctx, db, "explain "+fallibleExists)
		require.Contains(t, fallibleExistsPlan, "IS TRUE")
		requireQueryError(fallibleExists)

		readBooleans := func(query string) ([]bool, error) {
			rows, err := db.QueryContext(ctx, query)
			if err != nil {
				return nil, err
			}
			defer rows.Close()
			var values []bool
			for rows.Next() {
				var value bool
				if err := rows.Scan(&value); err != nil {
					return nil, err
				}
				values = append(values, value)
			}
			return values, rows.Err()
		}
		for _, predicate := range []string{
			"hll_cardinality(cast(h.payload as varbinary)) = p.id",
			"coalesce(hll_cardinality(cast(h.payload as varbinary)), 0) = coalesce(p.id, 0)",
		} {
			for _, outer := range []string{"p.id < 0", "p.id = 1"} {
				// Explicit IS TRUE supplies the historical non-hash predicate
				// control; empty filters do not universally suppress legacy errors.
				query := "select exists(select h.payload from invalid_hll h where " + predicate +
					" order by h.payload) from probe p where " + outer
				control := "select exists(select h.payload from invalid_hll h where (" + predicate +
					") is true order by h.payload) from probe p where " + outer
				require.Contains(t, explainSQL(t, ctx, db, "explain "+query), "IS TRUE")
				want, controlErr := readBooleans(control)
				got, queryErr := readBooleans(query)
				if controlErr != nil {
					require.Error(t, queryErr)
					var expected, actual *mysql.MySQLError
					require.True(t, errors.As(controlErr, &expected))
					require.True(t, errors.As(queryErr, &actual))
					require.Equal(t, expected.Number, actual.Number)
					require.Equal(t, expected.SQLState, actual.SQLState)
				} else {
					require.NoError(t, queryErr)
					require.Equal(t, want, got)
				}
				if outer == "p.id = 1" {
					require.Error(t, queryErr, "active malformed HLL must still fail")
				}
				var healthy int
				require.NoError(t, db.QueryRowContext(ctx, "select 1").Scan(&healthy))
				require.Equal(t, 1, healthy)
			}
		}

		const fallibleOrExists = `select p.id from probe p where p.id < 0 and (
			exists(select 1 from invalid_hll h1
				where hll_cardinality(cast(h1.payload as varbinary)) = p.id) or
			exists(select 1 from invalid_hll h2
				where hll_cardinality(cast(h2.payload as varbinary)) = p.id))`
		fallibleOrPlan := explainSQL(t, ctx, db, "explain "+fallibleOrExists)
		require.NotContains(t, fallibleOrPlan, "Union All")
		requireQueryError(fallibleOrExists)

		const fallibleDNF = `select p.id from probe p join invalid_hll h on
			(hll_cardinality(cast(h.payload as varbinary)) = p.id and p.id = 1) or
			(hll_cardinality(cast(h.payload as varbinary)) = p.id and p.id = 2)
			where p.id < 0`
		require.Empty(t, readIDs(fallibleDNF))
	})
}
