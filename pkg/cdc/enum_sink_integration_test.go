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
	"os"
	"testing"
	"time"

	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	plan2 "github.com/matrixorigin/matrixone/pkg/sql/plan"
	"github.com/stretchr/testify/require"
)

// The DSN must point at a disposable MySQL database and enable multiStatements.
func TestCDCEnumSinkIntegration(t *testing.T) {
	dsn := os.Getenv("MO_CDC_ENUM_TEST_DSN")
	if dsn == "" {
		t.Skip("MO_CDC_ENUM_TEST_DSN is not set")
	}
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	db, err := sql.Open("mysql-mo", dsn)
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })
	db.SetMaxOpenConns(1)
	_, err = db.ExecContext(ctx, "set session sql_mode='STRICT_TRANS_TABLES'")
	require.NoError(t, err)
	var database string
	require.NoError(t, db.QueryRowContext(ctx, "select database()").Scan(&database))
	require.NotEmpty(t, database)
	name := "__mo_cdc_enum_zero" // Must not collide with the temporary donor.
	target := quoteSQLIdentifier(database) + "." + quoteSQLIdentifier(name)
	_, err = db.ExecContext(ctx, "create table "+target+" (id int primary key check(id > 0),e enum('2','','A') collate utf8mb4_bin,f enum('q','') collate utf8mb4_bin)")
	require.NoError(t, err)
	t.Cleanup(func() { _, _ = db.ExecContext(context.Background(), "drop table if exists "+target) })

	enumType := func(members []string) plan.Type {
		payload, encoding, encodeErr := types.EncodeEnumMembers(members)
		require.NoError(t, encodeErr)
		return plan.Type{Id: int32(types.T_enum), Enumvalues: payload, Charset: encoding, EnumCollation: types.EnumCollationUTF8Bin}
	}
	def := &plan.TableDef{
		Cols: []*plan.ColDef{
			{Name: "id", Typ: plan.Type{Id: int32(types.T_int32)}},
			{Name: "e", Typ: enumType([]string{"2", "", "A"})},
			{Name: "f", Typ: enumType([]string{"q", ""})},
		},
		Pkey: &plan.PrimaryKeyDef{Names: []string{"id"}}, Name2ColIndex: map[string]int32{"id": 0},
	}
	builder, err := NewCDCStatementBuilder(database, name, def, 4096, false, omitGeneratedContractFor(def))
	require.NoError(t, err)
	info := &DbTableInfo{SinkDbName: database, SinkTblName: name, SourceTblId: 1}
	sinkType := CDCSinkType_MySQL
	if os.Getenv("MO_CDC_ENUM_TEST_SINK_MO") == "1" {
		sinkType = CDCSinkType_MO
	}
	require.NoError(t, verifyCDCTargetTableWithQuery(ctx, db, info, def, sinkType))
	_, err = db.ExecContext(ctx, "alter table "+target+" modify e enum('2','','A') collate utf8mb4_general_ci")
	require.NoError(t, err)
	require.ErrorContains(t, verifyCDCTargetTableWithQuery(ctx, db, info, def, sinkType), "collation differs")
	_, err = db.ExecContext(ctx, "alter table "+target+" modify e enum('2','','A') collate utf8mb4_bin")
	require.NoError(t, err)
	mp, err := mpool.NewMPool("cdc-enum-integration", 0, mpool.NoFixed)
	require.NoError(t, err)
	defer mpool.DeleteMPool(mp)
	bat := batch.NewWithSize(3)
	bat.Vecs[0] = vector.NewVec(types.T_int32.ToType(), mp)
	bat.Vecs[1] = vector.NewVec(types.T_enum.ToType(), mp)
	bat.Vecs[2] = vector.NewVec(types.T_enum.ToType(), mp)
	defer bat.Clean(mp)
	for _, row := range []struct {
		id   int32
		e, f types.Enum
		null bool
	}{{1, 1, 2, false}, {2, 0, 0, false}, {5, 0, 2, false}, {3, 2, 0, true}, {4, 3, 1, false}} {
		require.NoError(t, vector.AppendFixed(bat.Vecs[0], row.id, false, mp))
		require.NoError(t, vector.AppendFixed(bat.Vecs[1], row.e, false, mp))
		require.NoError(t, vector.AppendFixed(bat.Vecs[2], row.f, row.null, mp))
	}
	bat.SetRowCount(5)
	strict := func(context.Context) (bool, error) { return true, nil }
	ordinals := vector.MustFixedColWithTypeCheck[types.Enum](bat.Vecs[1])
	ordinals[0] = 4
	_, err = builder.BuildInsertSQL(ctx, bat, types.TS{}, types.TS{}, strict)
	require.ErrorContains(t, err, "invalid stored ENUM ordinal")
	ordinals[0] = 0
	builder.maxSQLSize = 200
	_, err = builder.BuildInsertSQL(ctx, bat, types.TS{}, types.TS{}, strict)
	require.ErrorContains(t, err, "single row too large")
	ordinals[0] = 1
	builder.maxSQLSize = 4096
	statements, err := builder.BuildInsertSQL(ctx, bat, types.TS{}, types.TS{}, strict)
	require.NoError(t, err)
	require.Len(t, statements, 3)

	// A failed donor statement leaves a temporary table on this connection;
	// retry must clean it up and must not retain rows from the failed transaction.
	tx, err := db.BeginTx(ctx, nil)
	require.NoError(t, err)
	_, err = tx.ExecContext(ctx, string(statements[0][v2SQLBufReserved:]))
	require.NoError(t, err)
	bad := bytes.Replace(statements[1][v2SQLBufReserved:], []byte("INSERT INTO "+target), []byte("INSERT INTO "+quoteSQLIdentifier(database)+".`missing_cdc_enum_target`"), 1)
	require.NotEqual(t, statements[1][v2SQLBufReserved:], bad)
	_, err = tx.ExecContext(ctx, string(bad))
	require.Error(t, err)
	require.NoError(t, tx.Rollback())
	var count int
	require.NoError(t, db.QueryRowContext(ctx, "select count(*) from "+target).Scan(&count))
	require.Zero(t, count)

	tx, err = db.BeginTx(ctx, nil)
	require.NoError(t, err)
	for _, statement := range statements {
		_, err = tx.ExecContext(ctx, string(statement[v2SQLBufReserved:]))
		require.NoError(t, err, string(statement[v2SQLBufReserved:]))
	}
	require.NoError(t, tx.Commit())

	// IGNORE applies only to donor creation: an unrelated target constraint
	// still fails and the entire transaction can be rolled back.
	badBatch := batch.NewWithSize(3)
	badBatch.Vecs[0] = vector.NewVec(types.T_int32.ToType(), mp)
	badBatch.Vecs[1] = vector.NewVec(types.T_enum.ToType(), mp)
	badBatch.Vecs[2] = vector.NewVec(types.T_enum.ToType(), mp)
	defer badBatch.Clean(mp)
	for _, id := range []int32{6, -1} {
		require.NoError(t, vector.AppendFixed(badBatch.Vecs[0], id, false, mp))
		require.NoError(t, vector.AppendFixed(badBatch.Vecs[1], types.Enum(0), false, mp))
		require.NoError(t, vector.AppendFixed(badBatch.Vecs[2], types.Enum(1), false, mp))
	}
	badBatch.SetRowCount(2)
	badStatements, err := builder.BuildInsertSQL(ctx, badBatch, types.TS{}, types.TS{}, strict)
	require.NoError(t, err)
	require.Len(t, badStatements, 1)
	tx, err = db.BeginTx(ctx, nil)
	require.NoError(t, err)
	_, err = tx.ExecContext(ctx, string(badStatements[0][v2SQLBufReserved:]))
	require.Error(t, err)
	require.NoError(t, tx.Rollback())
	require.NoError(t, db.QueryRowContext(ctx, "select count(*) from "+target+" where id=6").Scan(&count))
	require.Zero(t, count)

	rows, err := db.QueryContext(ctx, "select id,e+0,f+0 from "+target+" order by id")
	require.NoError(t, err)
	defer rows.Close()
	var got [][3]sql.NullInt64
	for rows.Next() {
		var row [3]sql.NullInt64
		require.NoError(t, rows.Scan(&row[0], &row[1], &row[2]))
		got = append(got, row)
	}
	require.NoError(t, rows.Err())
	require.Equal(t, [][3]sql.NullInt64{
		{{Int64: 1, Valid: true}, {Int64: 1, Valid: true}, {Int64: 2, Valid: true}},
		{{Int64: 2, Valid: true}, {Int64: 0, Valid: true}, {Int64: 0, Valid: true}},
		{{Int64: 3, Valid: true}, {Int64: 2, Valid: true}, {}},
		{{Int64: 4, Valid: true}, {Int64: 3, Valid: true}, {Int64: 1, Valid: true}},
		{{Int64: 5, Valid: true}, {Int64: 0, Valid: true}, {Int64: 2, Valid: true}},
	}, got)

	// The target's actual session mode must drive CDC's zero-ordinal path.
	// MatrixOne returns the literal TRADITIONAL instead of expanding the mode.
	require.NoError(t, rows.Close())
	_, err = db.ExecContext(ctx, "set session sql_mode='TRADITIONAL'")
	require.NoError(t, err)
	if sinkType == CDCSinkType_MO {
		var mode string
		require.NoError(t, db.QueryRowContext(ctx, "select @@session.sql_mode").Scan(&mode))
		require.Equal(t, "TRADITIONAL", mode)
	}
	executor := &Executor{conn: db, retryTimes: 0}
	executor.initRetryPolicy()
	sinker := NewMysqlSinker2(executor, 1, "test", info, nil, builder, NewCdcActiveRoutine())
	sendTraditional := func(id int32) error {
		bat := batch.NewWithSize(3)
		bat.Vecs[0] = vector.NewVec(types.T_int32.ToType(), mp)
		bat.Vecs[1] = vector.NewVec(types.T_enum.ToType(), mp)
		bat.Vecs[2] = vector.NewVec(types.T_enum.ToType(), mp)
		require.NoError(t, vector.AppendFixed(bat.Vecs[0], id, false, mp))
		require.NoError(t, vector.AppendFixed(bat.Vecs[1], types.Enum(0), false, mp))
		require.NoError(t, vector.AppendFixed(bat.Vecs[2], types.Enum(2), false, mp))
		bat.SetRowCount(1)
		return sinker.handleInsertBatch(ctx, NewInsertBatchCommand(bat, mp, types.TS{}, types.TS{}))
	}
	require.NoError(t, executor.BeginTx(ctx))
	defer executor.RollbackTx(ctx)
	require.NoError(t, sendTraditional(6))
	require.NoError(t, executor.CommitTx(ctx))
	require.NoError(t, sendTraditional(7)) // standalone borrows the same session
	var traditionalCount int
	require.NoError(t, db.QueryRowContext(ctx, "select count(*) from "+target+" where id in (6,7) and e+0=0").Scan(&traditionalCount))
	require.Equal(t, 2, traditionalCount)

	// A zero primary key must match only the error member, not the empty label.
	pkTarget := quoteSQLIdentifier(database) + ".`cdc_enum_pk_test`"
	_, err = db.ExecContext(ctx, "create table "+pkTarget+" (e enum('','a') primary key)")
	require.NoError(t, err)
	t.Cleanup(func() { _, _ = db.ExecContext(context.Background(), "drop table if exists "+pkTarget) })
	_, err = db.ExecContext(ctx, "insert ignore into "+pkTarget+" values (0),(1)")
	require.NoError(t, err)
	pkDef := &plan.TableDef{
		Cols: []*plan.ColDef{{Name: "e", Typ: enumType([]string{"", "a"})}},
		Pkey: &plan.PrimaryKeyDef{Names: []string{"e"}}, Name2ColIndex: map[string]int32{"e": 0},
	}
	pkBuilder, err := NewCDCStatementBuilder(database, "cdc_enum_pk_test", pkDef, 4096, false, omitGeneratedContractFor(pkDef))
	require.NoError(t, err)
	key, err := pkBuilder.formatDeleteRow(ctx, types.Enum(0))
	require.NoError(t, err)
	_, err = db.ExecContext(ctx, "delete from "+pkTarget+" where e in ("+string(key)+")")
	require.NoError(t, err)
	var remaining int
	require.NoError(t, db.QueryRowContext(ctx, "select e+0 from "+pkTarget).Scan(&remaining))
	require.Equal(t, 1, remaining)

	// Ordered labels are data, including SQL quotes, backslashes and commas.
	specialTarget := quoteSQLIdentifier(database) + ".`cdc_enum_special_test`"
	specialType := enumType([]string{"a'b", `c\d`, "x,y", ""})
	_, err = db.ExecContext(ctx, "create table "+specialTarget+" (id int primary key,e "+plan2.FormatColType(specialType)+" collate utf8mb4_bin)")
	require.NoError(t, err)
	t.Cleanup(func() { _, _ = db.ExecContext(context.Background(), "drop table if exists "+specialTarget) })
	specialDef := &plan.TableDef{
		Cols: []*plan.ColDef{{Name: "id", Typ: plan.Type{Id: int32(types.T_int32)}}, {Name: "e", Typ: specialType}},
		Pkey: &plan.PrimaryKeyDef{Names: []string{"id"}}, Name2ColIndex: map[string]int32{"id": 0},
	}
	specialInfo := &DbTableInfo{SinkDbName: database, SinkTblName: "cdc_enum_special_test", SourceTblId: 1}
	require.NoError(t, verifyCDCTargetTableWithQuery(ctx, db, specialInfo, specialDef, sinkType))
	specialDef.Cols[1].Typ = enumType([]string{"x,y", `c\d`, "a'b", ""})
	require.ErrorContains(t, verifyCDCTargetTableWithQuery(ctx, db, specialInfo, specialDef, sinkType), "differs from source")
}

// Test both transaction and standalone handlers with a MySQL user that has
// normal DML grants but cannot create a temporary table.
func TestCDCEnumSinkNonStrictRestrictedUser(t *testing.T) {
	adminDSN := os.Getenv("MO_CDC_ENUM_TEST_DSN")
	userDSN := os.Getenv("MO_CDC_ENUM_RESTRICTED_TEST_DSN")
	if adminDSN == "" || userDSN == "" {
		t.Skip("MySQL admin and restricted-user DSNs are required")
	}
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	admin, err := sql.Open("mysql-mo", adminDSN)
	require.NoError(t, err)
	t.Cleanup(func() { _ = admin.Close() })
	user, err := sql.Open("mysql-mo", userDSN)
	require.NoError(t, err)
	t.Cleanup(func() { _ = user.Close() })
	user.SetMaxOpenConns(1)
	var database string
	require.NoError(t, admin.QueryRowContext(ctx, "select database()").Scan(&database))
	target := quoteSQLIdentifier(database) + ".`cdc_enum_restricted_test`"
	_, err = admin.ExecContext(ctx, "create table "+target+" (id int primary key,e enum('','a'))")
	require.NoError(t, err)
	t.Cleanup(func() { _, _ = admin.ExecContext(context.Background(), "drop table if exists "+target) })
	_, err = user.ExecContext(ctx, "create temporary table "+quoteSQLIdentifier(database)+".`cdc_forbidden_temp`(i int)")
	require.Error(t, err, "fixture user must not have CREATE TEMPORARY TABLES")
	_, err = user.ExecContext(ctx, "set session sql_mode=''")
	require.NoError(t, err)
	payload, encoding, err := types.EncodeEnumMembers([]string{"", "a"})
	require.NoError(t, err)
	def := &plan.TableDef{
		Cols: []*plan.ColDef{
			{Name: "id", Typ: plan.Type{Id: int32(types.T_int32)}},
			{Name: "e", Typ: plan.Type{Id: int32(types.T_enum), Enumvalues: payload, Charset: encoding, EnumCollation: types.EnumCollationUTF8Bin}},
		},
		Pkey: &plan.PrimaryKeyDef{Names: []string{"id"}}, Name2ColIndex: map[string]int32{"id": 0},
	}
	builder, err := NewCDCStatementBuilder(database, "cdc_enum_restricted_test", def, 4096, false, omitGeneratedContractFor(def))
	require.NoError(t, err)
	mp, err := mpool.NewMPool("cdc-enum-restricted", 0, mpool.NoFixed)
	require.NoError(t, err)
	defer mpool.DeleteMPool(mp)
	newBatch := func() *batch.Batch {
		bat := batch.NewWithSize(2)
		bat.Vecs[0] = vector.NewVec(types.T_int32.ToType(), mp)
		bat.Vecs[1] = vector.NewVec(types.T_enum.ToType(), mp)
		for _, row := range []struct {
			id      int32
			ordinal types.Enum
		}{{1, 0}, {2, 0}, {3, 1}} {
			require.NoError(t, vector.AppendFixed(bat.Vecs[0], row.id, false, mp))
			require.NoError(t, vector.AppendFixed(bat.Vecs[1], row.ordinal, false, mp))
		}
		bat.SetRowCount(3)
		return bat
	}
	executor := &Executor{conn: user, retryTimes: 0}
	executor.initRetryPolicy()
	sinker := NewMysqlSinker2(executor, 1, "test", &DbTableInfo{SinkDbName: database, SinkTblName: "cdc_enum_restricted_test"}, nil, builder, NewCdcActiveRoutine())
	send := func() error {
		return sinker.handleInsertBatch(ctx, NewInsertBatchCommand(newBatch(), mp, types.TS{}, types.TS{}))
	}
	// An active target transaction must keep the actual session mode and roll
	// back as a unit; a retry should write the same three physical ordinals.
	require.NoError(t, executor.BeginTx(ctx))
	require.NoError(t, send())
	require.NoError(t, executor.RollbackTx(ctx))
	var count int
	require.NoError(t, admin.QueryRowContext(ctx, "select count(*) from "+target).Scan(&count))
	require.Zero(t, count)
	require.NoError(t, executor.BeginTx(ctx))
	require.NoError(t, send())
	require.NoError(t, executor.CommitTx(ctx))
	// Standalone execution borrows and releases the same session for mode and
	// writes, even if the connection pool contains only one connection.
	require.NoError(t, send())
	var ordinals string
	require.NoError(t, admin.QueryRowContext(ctx, "select group_concat(e+0 order by id) from "+target).Scan(&ordinals))
	require.Equal(t, "0,0,1", ordinals)
}
