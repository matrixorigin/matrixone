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

package cdc

import (
	"bytes"
	"context"
	"database/sql"
	"fmt"
	"net"
	"os"
	"strconv"
	"testing"
	"time"

	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/common/sqlquote"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/mysql"
	"github.com/stretchr/testify/require"
)

// MO_CDC_ENUM_TEST_DSN must designate a disposable MySQL-compatible database
// and enable multiStatements. This exercises the SQL sink against a real server.
func TestCDCEnumSQLSinkIntegration(t *testing.T) {
	dsn := os.Getenv("MO_CDC_ENUM_TEST_DSN")
	if dsn == "" {
		t.Skip("MO_CDC_ENUM_TEST_DSN is not set")
	}
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	db, err := sql.Open("mysql-mo", dsn)
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })
	db.SetMaxOpenConns(1)
	var database string
	require.NoError(t, db.QueryRowContext(ctx, "select database()").Scan(&database))
	require.NotEmpty(t, database)
	// This exact target name used to be shadowed by the temporary donor.
	name := "__mo_cdc_enum_zero"
	table := sqlquote.QualifiedIdent(database, name)
	// The destination has a different physical column order than the source.
	_, err = db.ExecContext(ctx, "create table "+table+" (id int primary key,other enum('q','') collate utf8mb4_bin,e enum('2','','A') collate utf8mb4_bin)")
	require.NoError(t, err)
	t.Cleanup(func() {
		cleanup, cancelCleanup := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancelCleanup()
		_, _ = db.ExecContext(cleanup, "drop table if exists "+table)
	})
	def := &plan.TableDef{
		Cols: []*plan.ColDef{
			{Name: "id", Typ: plan.Type{Id: int32(types.T_int32)}},
			{Name: "e", Typ: plan.Type{Id: int32(types.T_enum), Enumvalues: "3#1:20:1:A", EnumEncoding: 1, EnumCollation: types.EnumCollationUTF8Bin}},
			{Name: "other", Typ: plan.Type{Id: int32(types.T_enum), Enumvalues: "2#1:q0:", EnumEncoding: 1, EnumCollation: types.EnumCollationUTF8Bin}},
		},
		Pkey: &plan.PrimaryKeyDef{Names: []string{"id"}}, Name2ColIndex: map[string]int32{"id": 0},
	}
	require.NoError(t, validateSinkEnumSchema(ctx, db, database, name, def, false))
	legacy := &plan.TableDef{Cols: []*plan.ColDef{{
		Name: "e", Typ: plan.Type{Id: int32(types.T_enum), Enumvalues: "2,,A"},
	}}}
	require.NoError(t, validateSinkEnumSchema(ctx, db, database, name, legacy, false))
	builder, err := NewCDCStatementBuilder(database, name, def, 4096, false)
	require.NoError(t, err)
	mp, err := mpool.NewMPool("cdc-enum-integration", 0, mpool.NoFixed)
	require.NoError(t, err)
	t.Cleanup(func() { mpool.DeleteMPool(mp) })
	bat := batch.NewWithSize(3)
	bat.Vecs[0] = vector.NewVec(types.T_int32.ToType())
	bat.Vecs[1] = vector.NewVec(types.T_enum.ToType())
	bat.Vecs[2] = vector.NewVec(types.T_enum.ToType())
	t.Cleanup(func() { bat.Clean(mp) })
	for _, row := range []struct {
		id          int32
		first, last types.Enum
		null        bool
	}{{1, 1, 2, false}, {2, 0, 0, false}, {3, 2, 0, true}, {4, 3, 1, false}} {
		require.NoError(t, vector.AppendFixed(bat.Vecs[0], row.id, false, mp))
		require.NoError(t, vector.AppendFixed(bat.Vecs[1], row.first, false, mp))
		require.NoError(t, vector.AppendFixed(bat.Vecs[2], row.last, row.null, mp))
	}
	bat.SetRowCount(4)
	statements, err := builder.BuildInsertSQL(ctx, bat, types.TS{}, types.TS{})
	require.NoError(t, err)
	// A reconnected pooled connection need not retain the sink's default database.
	_, err = db.ExecContext(ctx, "use information_schema")
	require.NoError(t, err)
	executor := &Executor{conn: db}
	// Fail after creating the donor and writing the preceding row. The retry
	// must roll the row back and replace the leftover temporary table.
	require.NoError(t, executor.BeginTx(ctx))
	require.NoError(t, executor.ExecSQL(ctx, NewCdcActiveRoutine(), statements[0], false))
	missing := sqlquote.QualifiedIdent(database, fmt.Sprintf("missing_%d", time.Now().UnixNano()))
	badStatement := bytes.Replace(statements[1], []byte("REPLACE INTO "+table), []byte("REPLACE INTO "+missing), 1)
	require.NotEqual(t, statements[1], badStatement)
	require.Error(t, executor.ExecSQL(ctx, NewCdcActiveRoutine(), badStatement, false))
	require.NoError(t, executor.RollbackTx(ctx))
	var count int
	require.NoError(t, db.QueryRowContext(ctx, "select count(*) from "+table).Scan(&count))
	require.Zero(t, count)
	require.NoError(t, executor.BeginTx(ctx))
	for _, statement := range statements {
		require.NoError(t, executor.ExecSQL(ctx, NewCdcActiveRoutine(), statement, false))
	}
	require.NoError(t, executor.CommitTx(ctx))
	var got []string
	func() {
		rows, err := db.QueryContext(ctx, "select id,e+0,other+0 from "+table+" order by id")
		require.NoError(t, err)
		defer rows.Close()
		for rows.Next() {
			var id, first int
			var last sql.NullInt64
			require.NoError(t, rows.Scan(&id, &first, &last))
			got = append(got, fmt.Sprintf("%d/%d/%v/%d", id, first, last.Valid, last.Int64))
		}
		require.NoError(t, rows.Err())
	}()
	require.Equal(t, []string{"1/1/true/2", "2/0/true/0", "3/2/false/0", "4/3/true/1"}, got)
	_, err = db.ExecContext(ctx, "alter table "+table+" modify e enum('A','','2') collate utf8mb4_bin")
	require.NoError(t, err)
	require.ErrorContains(t, validateSinkEnumSchema(ctx, db, database, name, def, false), "different ordered members")
	_, err = db.ExecContext(ctx, "alter table "+table+" modify e enum('2','','A') character set utf8mb3 collate utf8mb3_bin")
	require.NoError(t, err)
	require.ErrorContains(t, validateSinkEnumSchema(ctx, db, database, name, def, false), "different collation")
}

// A 4.2 table default affects ENUM but not ordinary string columns. Creating
// a MySQL sink must not accidentally apply that default to its other columns.
func TestCDCEnumMySQLTableDefault(t *testing.T) {
	dsn := os.Getenv("MO_CDC_ENUM_TEST_DSN")
	if dsn == "" {
		t.Skip("MO_CDC_ENUM_TEST_DSN is not set")
	}
	config, err := mysql.ParseDSN(dsn)
	require.NoError(t, err)
	host, portText, err := net.SplitHostPort(config.Addr)
	require.NoError(t, err)
	port, err := strconv.Atoi(portText)
	require.NoError(t, err)
	require.NotEmpty(t, config.DBName)
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	db, err := sql.Open("mysql-mo", dsn)
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })
	name := fmt.Sprintf("cdc_enum_default_%d", time.Now().UnixNano())
	qualified := sqlquote.QualifiedIdent(config.DBName, name)
	t.Cleanup(func() {
		cleanup, stop := context.WithTimeout(context.Background(), 5*time.Second)
		defer stop()
		_, _ = db.ExecContext(cleanup, "drop table if exists "+qualified)
	})
	def := &plan.TableDef{
		Name: name, DbName: config.DBName, DefaultCharset: types.EnumCollationGeneralCI,
		Cols: []*plan.ColDef{
			{Name: "id", Typ: plan.Type{Id: int32(types.T_int32)}, Default: &plan.Default{}},
			{Name: "s", Typ: plan.Type{Id: int32(types.T_varchar), Width: 32}, Default: &plan.Default{NullAbility: true}},
			{Name: "e", Typ: plan.Type{Id: int32(types.T_enum), Enumvalues: "2#1:A1:B", EnumEncoding: 1, EnumCollation: types.EnumCollationUTF8Bin}, Default: &plan.Default{NullAbility: true}},
		},
		Pkey: &plan.PrimaryKeyDef{Names: []string{"id"}}, Name2ColIndex: map[string]int32{"id": 0, "s": 1, "e": 2},
	}
	sink, err := CreateMysqlSinker2(ctx, UriInfo{SinkTyp: CDCSinkType_MySQL, User: config.User, Password: config.Passwd, Ip: host, Port: port},
		1, "enum-table-default", &DbTableInfo{SinkDbName: config.DBName, SinkTblName: name}, nil, def,
		0, time.Second, NewCdcActiveRoutine(), 1<<20, CDCDefaultSendSqlTimeout)
	require.NoError(t, err)
	defer sink.Close()
	var dbCollation, textCollation, enumCollation string
	require.NoError(t, db.QueryRowContext(ctx, "select default_collation_name from information_schema.schemata where schema_name=?", config.DBName).Scan(&dbCollation))
	require.NotEqual(t, "utf8mb4_general_ci", dbCollation, "the control must differ from the source table default")
	require.NoError(t, db.QueryRowContext(ctx, "select collation_name from information_schema.columns where table_schema=? and table_name=? and column_name='s'", config.DBName, name).Scan(&textCollation))
	require.NoError(t, db.QueryRowContext(ctx, "select collation_name from information_schema.columns where table_schema=? and table_name=? and column_name='e'", config.DBName, name).Scan(&enumCollation))
	require.Equal(t, dbCollation, textCollation)
	require.Equal(t, "utf8mb4_bin", enumCollation)
}
