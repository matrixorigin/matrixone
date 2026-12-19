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
	"encoding/json"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	sqlplan "github.com/matrixorigin/matrixone/pkg/sql/plan"
	"github.com/stretchr/testify/require"
)

func TestUnixTimestampViewUpgrade(t *testing.T) {
	RunBaseClusterTests(t, func(cluster Cluster) {
		ctx, cancel := context.WithTimeout(t.Context(), 2*time.Minute)
		defer cancel()
		cn, err := cluster.GetCNService(0)
		require.NoError(t, err)
		db, err := sql.Open("mysql", fmt.Sprintf("dump:111@tcp(127.0.0.1:%d)/", cn.GetServiceConfig().CN.Frontend.Port))
		require.NoError(t, err)
		defer db.Close()
		conn, err := db.Conn(ctx)
		require.NoError(t, err)
		defer conn.Close()
		exec := func(q string) {
			t.Helper()
			_, err := conn.ExecContext(ctx, q)
			require.NoError(t, err, q)
		}
		const database = "epoch_view_26979"
		exec("create database " + database)
		defer exec("drop database " + database)
		exec("use " + database)
		exec("set time_zone='+00:00'")
		exec("create table vt(ts timestamp(3), s double, d datetime(6), a decimal(12,0), b decimal(20,0), c decimal(45,0))")
		exec("insert into vt values ('2024-02-29 23:59:59.125',32536771199.5,'3001-01-18 23:59:59.500000',1,1,1)")

		// Model both halves of a v4.2.9 definition, the SQL JSON and the
		// separately persisted column metadata. Bind the same SQL afresh.
		views := []struct {
			name, body, col string
			typ             plan.Type
		}{
			{"ve", "select unix_timestamp(ts) as u from vt", "u", plan.Type{Id: int32(types.T_int64)}},
			{"vf", "select ts from vt where unix_timestamp(ts)=1709251199", "ts", plan.Type{Id: int32(types.T_timestamp), Width: 3, Scale: 3}},
			{"vj", "select l.ts from vt l join vt r on unix_timestamp(l.ts)=1709251199 and l.ts=r.ts", "ts", plan.Type{Id: int32(types.T_timestamp), Width: 3, Scale: 3}},
			{"vr", "select unix_timestamp(from_unixtime(s)) as u from vt", "u", plan.Type{Id: int32(types.T_int64)}},
		}
		for _, v := range views {
			ddl := "create view " + v.name + " as " + v.body
			raw, err := json.Marshal(sqlplan.ViewData{Stmt: ddl, DefaultDatabase: database, SecurityType: "DEFINER"})
			require.NoError(t, err)
			require.NotContains(t, string(raw), "fresh_epoch_semantics")
			cols := []*plan.ColDef{{Name: v.col, Alg: plan.CompressType_Lz4, Typ: v.typ, Default: &plan.Default{NullAbility: true}}}
			createStoredTestView(t, ctx, cn, database, v.name, ddl, raw, cols)
			exec("create view new_" + v.name + " as " + v.body)
		}
		exec("create view nested_v as select ve.u as old_u,new_ve.u as new_u,unix_timestamp(ts) as outer_u from ve cross join new_ve cross join vt")
		check := func(query string, names, values []string, scales []int64) {
			t.Helper()
			stmt, err := conn.PrepareContext(ctx, query)
			require.NoError(t, err, query)
			defer stmt.Close()
			rows, err := stmt.QueryContext(ctx)
			require.NoError(t, err, query)
			defer rows.Close()
			cols, err := rows.ColumnTypes()
			require.NoError(t, err)
			require.Len(t, cols, len(names))
			dest := make([]any, len(cols))
			for i, col := range cols {
				require.Equal(t, names[i], col.DatabaseTypeName(), query)
				if scales[i] >= 0 {
					_, scale, ok := col.DecimalSize()
					require.True(t, ok)
					require.Equal(t, scales[i], scale, query)
				}
				dest[i] = new(string)
			}
			require.True(t, rows.Next(), query)
			require.NoError(t, rows.Scan(dest...))
			for i, v := range values {
				require.Equal(t, v, *dest[i].(*string), query)
			}
			require.False(t, rows.Next())
			require.NoError(t, rows.Err())
		}
		check("select * from nested_v", []string{"BIGINT", "DECIMAL", "DECIMAL"}, []string{"1709251199", "1709251199.125", "1709251199.125"}, []int64{-1, 3, 3})
		for _, name := range []string{"vf", "vj"} {
			for prefix, want := range map[string]int{"": 1, "new_": 0} {
				var count int
				require.NoError(t, conn.QueryRowContext(ctx, "select count(*) from "+prefix+name).Scan(&count))
				require.Equal(t, want, count, prefix+name)
			}
		}
		var old sql.NullInt64
		var fresh string
		require.NoError(t, conn.QueryRowContext(ctx, "select vr.u,new_vr.u from vr cross join new_vr").Scan(&old, &fresh))
		require.False(t, old.Valid)
		require.Equal(t, "32536771199.500000", fresh)

		const mask = "'%Y-%m-%d %H:%i:%s.%f'"
		const last = "3001-01-18 23:59:59.500000"
		var plain, formatted string
		var invalid, invalidFormatted sql.NullString
		require.NoError(t, conn.QueryRowContext(ctx, "select from_unixtime(unix_timestamp(d)),"+
			"from_unixtime(unix_timestamp(d),"+mask+"),from_unixtime(32536771200.000000),"+
			"from_unixtime(32536771200.000000,"+mask+") from vt").Scan(&plain, &formatted, &invalid, &invalidFormatted))
		require.Equal(t, last, plain)
		require.Equal(t, last, formatted)
		require.False(t, invalid.Valid)
		require.False(t, invalidFormatted.Valid)

		const integral = "select from_unixtime(a) as x,from_unixtime(b) as y,from_unixtime(c) as z,unix_timestamp(from_unixtime(b)) as u from vt"
		exec("create view integral_v as " + integral)
		const one = "1970-01-01 00:00:01"
		for _, query := range []string{integral, "select * from integral_v"} {
			check(query, []string{"DATETIME", "DATETIME", "DATETIME", "BIGINT"}, []string{one, one, one, "1"}, []int64{0, 0, 0, -1})
		}
		exec("create table integral_t as " + integral)
		exec("create table derived_t as select x,y,z,u from (" + integral + ") as derived")
		exec("create table like_t like integral_t")
		for _, name := range []string{"integral_v", "integral_t", "derived_t", "like_t"} {
			checkIntegralEpochColumns(t, ctx, conn, name)
			if name == "integral_v" {
				continue
			}
			var table, ddl string
			require.NoError(t, conn.QueryRowContext(ctx, "show create table "+name).Scan(&table, &ddl))
			require.Equal(t, 3, strings.Count(strings.ToLower(ddl), "datetime"), ddl)
			require.NotContains(t, strings.ToLower(ddl), "datetime(19)")
			if name != "like_t" {
				check("select * from "+name, []string{"DATETIME", "DATETIME", "DATETIME", "BIGINT"}, []string{one, one, one, "1"}, []int64{0, 0, 0, -1})
			}
			exec("truncate table " + name)
			checkIntegralEpochColumns(t, ctx, conn, name)
			var count int
			require.NoError(t, conn.QueryRowContext(ctx, "select count(*) from "+name).Scan(&count))
			require.Zero(t, count)
		}

		exec("create table t(s double, d decimal(20,6), i int, v varchar(100), fmt varchar(20))")
		exec("insert into t values (1.25,1.25,1,concat(repeat('0',75),'1.0e+1'),'%s.%f')")
		for _, tc := range []struct{ col, want string }{
			{"s", "01.250000"}, {"d", "01.250000"}, {"i", "01.000000"}, {"v", "10.000000"},
		} {
			col, want := tc.col, tc.want
			exec("prepare st from 'select from_unixtime(" + col + ", ?) from t'")
			for _, mask := range []string{"'%s.%f'", "''", "null", "'%s.%f'"} {
				exec("set @fmt = " + mask)
				var got sql.NullString
				require.NoError(t, conn.QueryRowContext(ctx, "execute st using @fmt").Scan(&got), col, mask)
				require.Equal(t, mask != "null", got.Valid)
				if mask == "'%s.%f'" {
					require.Equal(t, want, got.String, col)
				} else {
					require.Empty(t, got.String)
				}
			}
			exec("deallocate prepare st")
			func() {
				stmt, err := conn.PrepareContext(ctx, "select from_unixtime("+col+",fmt),from_unixtime("+col+",concat('%s.', '%f')) from t")
				require.NoError(t, err)
				defer stmt.Close()
				var rowMask, folded string
				require.NoError(t, stmt.QueryRowContext(ctx).Scan(&rowMask, &folded))
				require.Equal(t, want, rowMask, col)
				require.Equal(t, want, folded, col)
			}()
		}
		exec("insert into t values (1.25,1.25,1,'1.0e+1',''), (1.25,1.25,1,'1.0e+1',null)")
		func() {
			rows, err := conn.QueryContext(ctx, "select from_unixtime(s,fmt),from_unixtime(v) from t")
			require.NoError(t, err)
			defer rows.Close()
			var results []sql.NullString
			for rows.Next() {
				var formatted sql.NullString
				var dt string
				require.NoError(t, rows.Scan(&formatted, &dt))
				require.Equal(t, "1970-01-01 00:00:10.000000", dt)
				results = append(results, formatted)
			}
			require.NoError(t, rows.Err())
			require.ElementsMatch(t, []sql.NullString{{String: "01.250000", Valid: true}, {Valid: true}, {}}, results)
		}()
		for _, n := range []int{75, 76, 77} {
			zeros := strings.Repeat("0", n)
			for _, val := range []string{zeros + "1.0e+1", "+" + zeros + "100E-1", "1." + zeros + "E1"} {
				var dt, ss string
				require.NoError(t, conn.QueryRowContext(ctx, "select from_unixtime('"+val+"'),from_unixtime('"+val+"','%s.%f')").Scan(&dt, &ss))
				require.Equal(t, "1970-01-01 00:00:10.000000", dt)
				require.Equal(t, "10.000000", ss)
			}
		}

		exec("create table tx(a char(20),b varchar(20), c text)")
		exec("insert into tx values ('1+2','1-2','12junk')")
		for _, suffix := range []string{"", ",'%s.%f'"} {
			var value string
			for _, src := range []string{"'1+2'", "a", "b", "c"} {
				err := conn.QueryRowContext(ctx, "select from_unixtime("+src+suffix+") from tx").Scan(&value)
				require.ErrorContains(t, err, "invalid numeric string")
			}
			func() {
				stmt, err := conn.PrepareContext(ctx, "select from_unixtime(?"+suffix+")")
				require.NoError(t, err)
				defer stmt.Close()
				for _, bad := range []string{"1+2", "1-2", "1e+", "1e-2junk", "1e2+3"} {
					require.ErrorContains(t, stmt.QueryRowContext(ctx, bad).Scan(&value), "invalid numeric string")
				}
				for _, valid := range []string{"+1.25", "+1.25e+0", "125E-2", strings.Repeat("0", 76) + "125E-2", "1.25" + strings.Repeat("0", 77) + "e0"} {
					require.NoError(t, stmt.QueryRowContext(ctx, valid).Scan(&value))
					if suffix == "" {
						require.Equal(t, one+".250000", value)
					} else {
						require.Equal(t, "01.250000", value)
					}
				}
			}()
		}

		// CTAS over NOT NULL input columns must preserve nullable destination
		// metadata for FROM_UNIXTIME (out-of-range epochs return NULL) and
		// DATE_FORMAT (row-dependent empty masks return NULL).
		exec("create table src_nn(id int not null primary key, s double not null, d decimal(10,0) not null, dt datetime not null, fmt varchar(32) not null)")
		exec("insert into src_nn values " +
			"(1, 1.25, 1, '1970-01-01 00:00:01', '%Y-%m-%d %H:%i:%s'), " +
			"(2, -1, -5, '1970-01-01 00:00:01', '%Y-%m-%d'), " +
			"(3, 1.25, 1, '1970-01-01 00:00:01', ''), " +
			"(4, 32536771200, 1, '1970-01-01 00:00:01', '')")
		exec("create table ctas_nn as select id, " +
			"from_unixtime(s) as dt_dbl, " +
			"from_unixtime(d) as dt_dec, " +
			"from_unixtime(s, fmt) as fmt_col, " +
			"from_unixtime(s, '') as fmt_empty, " +
			"date_format(dt, fmt) as df_col " +
			"from src_nn")
		func() {
			rows, err := conn.QueryContext(ctx, "show columns from ctas_nn")
			require.NoError(t, err)
			defer rows.Close()
			nullability := make(map[string]string)
			for rows.Next() {
				var field, typ, nullable string
				var key, def, extra, comment any
				require.NoError(t, rows.Scan(&field, &typ, &nullable, &key, &def, &extra, &comment))
				nullability[field] = nullable
			}
			require.NoError(t, rows.Err())
			for _, col := range []string{"dt_dbl", "dt_dec", "fmt_col", "fmt_empty", "df_col"} {
				require.Equal(t, "YES", nullability[col], "CTAS column %s must be nullable", col)
			}
		}()
		func() {
			rows, err := conn.QueryContext(ctx, "select id, dt_dbl, dt_dec, fmt_col, fmt_empty, df_col from ctas_nn order by id")
			require.NoError(t, err)
			defer rows.Close()
			type ctasRow struct {
				id       int
				dtDbl    sql.NullString
				dtDec    sql.NullString
				fmtCol   sql.NullString
				fmtEmpty sql.NullString
				dfCol    sql.NullString
			}
			var got []ctasRow
			for rows.Next() {
				var r ctasRow
				require.NoError(t, rows.Scan(&r.id, &r.dtDbl, &r.dtDec, &r.fmtCol, &r.fmtEmpty, &r.dfCol))
				got = append(got, r)
			}
			require.NoError(t, rows.Err())
			require.Equal(t, []ctasRow{
				{
					id:       1,
					dtDbl:    sql.NullString{String: one + ".250000", Valid: true},
					dtDec:    sql.NullString{String: one, Valid: true},
					fmtCol:   sql.NullString{String: one, Valid: true},
					fmtEmpty: sql.NullString{String: "", Valid: true},
					dfCol:    sql.NullString{String: "1970-01-01 00:00:01", Valid: true},
				},
				{
					id:       2,
					dtDbl:    sql.NullString{Valid: false},
					dtDec:    sql.NullString{Valid: false},
					fmtCol:   sql.NullString{Valid: false},
					fmtEmpty: sql.NullString{Valid: false},
					dfCol:    sql.NullString{String: "1970-01-01", Valid: true},
				},
				{
					id:       3,
					dtDbl:    sql.NullString{String: one + ".250000", Valid: true},
					dtDec:    sql.NullString{String: one, Valid: true},
					fmtCol:   sql.NullString{String: "", Valid: true},
					fmtEmpty: sql.NullString{String: "", Valid: true},
					dfCol:    sql.NullString{Valid: false},
				},
				{
					id:       4,
					dtDbl:    sql.NullString{Valid: false},
					dtDec:    sql.NullString{String: one, Valid: true},
					fmtCol:   sql.NullString{Valid: false},
					fmtEmpty: sql.NullString{Valid: false},
					dfCol:    sql.NullString{Valid: false},
				},
			}, got)
		}()
	})
}

func checkIntegralEpochColumns(t *testing.T, ctx context.Context, conn *sql.Conn, name string) {
	t.Helper()
	rows, err := conn.QueryContext(ctx, "show columns from "+name)
	require.NoError(t, err)
	defer rows.Close()
	for _, want := range []string{"x", "y", "z", "u"} {
		var field, typ string
		var nullable, key, def, extra, comment any
		require.True(t, rows.Next(), name)
		require.NoError(t, rows.Scan(&field, &typ, &nullable, &key, &def, &extra, &comment))
		require.Equal(t, want, field)
		if field == "u" {
			require.Contains(t, typ, "BIGINT")
		} else {
			require.Equal(t, "DATETIME(0)", typ, name)
		}
	}
	require.False(t, rows.Next())
	require.NoError(t, rows.Err())
}
