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

package cdc

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"os"
	"testing"
	"time"

	"github.com/DATA-DOG/go-sqlmock"
	gomysql "github.com/go-sql-driver/mysql"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	mysql "github.com/matrixorigin/mysql"
	"github.com/stretchr/testify/require"
)

func TestCDCTargetKeyRevalidation(t *testing.T) {
	pk := func(column string, seq int64) []driver.Value {
		return []driver.Value{"PRIMARY", int64(0), seq, column, nil}
	}
	uk := func(name, column string, seq int64) []driver.Value {
		return []driver.Value{name, int64(0), seq, column, nil}
	}
	primary := [][]driver.Value{pk("id", 1), pk("part", 2)}
	original := append(append([][]driver.Value{}, primary...), uk("u", "g", 1), uk("u", "part", 2))
	for _, tc := range []struct {
		name     string
		keys     [][]driver.Value
		queryErr error
		rowErr   error
		wantErr  string
		retry    bool
	}{
		{name: "same", keys: original},
		{name: "rename and ordinary index", keys: append(append([][]driver.Value{}, primary...), uk("renamed", "g", 1), uk("renamed", "part", 2), []driver.Value{"nonunique", int64(1), int64(1), "g", nil})},
		{name: "removed primary part", keys: original[1:], wantErr: "primary key order is invalid"},
		{name: "reordered primary", keys: append([][]driver.Value{pk("part", 1), pk("id", 2)}, original[2:]...), wantErr: "changed key definition"},
		{name: "missing unique", keys: primary, wantErr: "changed key definition"},
		{name: "additional unique", keys: append(append([][]driver.Value{}, original...), uk("extra", "g", 1)), wantErr: "changed key definition"},
		{name: "duplicate unique definition", keys: append(append([][]driver.Value{}, original...), uk("extra", "g", 1), uk("extra", "part", 2)), wantErr: "changed key definition"},
		{name: "different unique order", keys: append(append([][]driver.Value{}, primary...), uk("u", "part", 1), uk("u", "g", 2)), wantErr: "changed key definition"},
		{name: "prefix", keys: append(append([][]driver.Value{}, primary...), []driver.Value{"u", int64(0), int64(1), "g", int64(1)}), wantErr: "prefix unique key"},
		{name: "unavailable keys", wantErr: "changed key definition"},
		{name: "query denied", queryErr: &gomysql.MySQLError{Number: 1142}, wantErr: "key definition revalidation failed"},
		{name: "query transient", queryErr: &gomysql.MySQLError{Number: 1213}, wantErr: "key definition revalidation failed", retry: true},
		{name: "row transient", keys: original, rowErr: &gomysql.MySQLError{Number: 1213}, wantErr: "key definition revalidation failed", retry: true},
	} {
		for _, sinkType := range []string{CDCSinkType_MO, CDCSinkType_MySQL} {
			t.Run(sinkType+"/"+tc.name, func(t *testing.T) {
				ctx := t.Context()
				db, mock, err := sqlmock.New()
				require.NoError(t, err)
				defer db.Close()
				info := &DbTableInfo{SinkDbName: "dst", SinkTblName: "t", TargetSinkType: sinkType,
					GenerationContract: &CDCTargetGenerationContract{
						Copy: []bool{true, true, true}, TargetNames: []string{"id", "part", "g"},
						TargetClass:         []byte{CDCColumnOrdinary, CDCColumnOrdinary, CDCColumnOrdinary},
						TargetDigest:        []uint64{7, 8, 9},
						ProjectionSensitive: true,
						targetKeys:          &cdcTargetKeys{primary: []string{"id", "part"}, unique: map[string]int{"g\x00part": 1}},
					}}
				mock.ExpectBegin()
				tx, err := db.BeginTx(ctx, nil)
				require.NoError(t, err)
				if sinkType == CDCSinkType_MO {
					mock.ExpectQuery("CALL mo_cdc_target_generation_signature").WillReturnRows(
						sqlmock.NewRows([]string{"column_ordinal", "column_name", "generation_class", "not_null", "typed_digest"}).
							AddRow(0, "id", "O", 1, 7).AddRow(1, "part", "O", 1, 8).AddRow(2, "g", "O", 0, 9))
				} else {
					mock.ExpectQuery("SELECT column_name, extra FROM information_schema.columns").WithArgs("dst", "t").
						WillReturnRows(sqlmock.NewRows([]string{"column_name", "extra"}).AddRow("id", "").AddRow("part", "").AddRow("g", ""))
				}

				var q *sqlmock.ExpectedQuery
				headers := []string{"index_name", "non_unique", "seq_in_index", "column_name", "sub_part"}
				if sinkType == CDCSinkType_MO {
					q = mock.ExpectQuery("SHOW INDEX FROM `dst`.`t`")
					// Real SHOW includes other display fields and may use a
					// different order from the portable statistics query.
					headers = []string{"Table", "Non_unique", "Key_name", "Seq_in_index", "Column_name", "Sub_part", "Index_type"}
				} else {
					q = mock.ExpectQuery("SELECT index_name, non_unique, seq_in_index, column_name, sub_part FROM information_schema.statistics").WithArgs("dst", "t")
				}
				if tc.queryErr != nil {
					q.WillReturnError(tc.queryErr)
				} else {
					rows := sqlmock.NewRows(headers)
					for _, key := range tc.keys {
						if sinkType == CDCSinkType_MO {
							rows.AddRow("t", key[1], key[0], key[2], key[3], key[4], "BTREE")
						} else {
							rows.AddRow(key...)
						}
					}
					if tc.rowErr != nil {
						rows.RowError(0, tc.rowErr)
					}
					q.WillReturnRows(rows)
				}
				err = revalidateCDCTargetGeneration(ctx, tx, info)
				if tc.wantErr == "" {
					require.NoError(t, err)
				} else {
					require.ErrorContains(t, err, tc.wantErr)
					retry, _ := ClassifyRetryableError(err)
					require.Equal(t, tc.retry, retry)
				}
				mock.ExpectRollback()
				require.NoError(t, tx.Rollback())
				require.NoError(t, mock.ExpectationsWereMet())
			})
		}
	}
}

// A partial or ambiguous SHOW shape must not become an admitted empty or
// padded key contract, even if the rows themselves appear valid.
func TestCDCTargetShowIndexRejectsMalformedHeader(t *testing.T) {
	for _, tc := range []struct {
		name    string
		headers []string
		want    string
	}{
		{"missing sub part", []string{"Key_name", "Non_unique", "Seq_in_index", "Column_name"}, "incomplete key metadata headers"},
		{"duplicate key name", []string{"Key_name", "Non_unique", "Seq_in_index", "Column_name", "Sub_part", "KEY_NAME"}, "repeats key metadata header"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			db, mock, err := sqlmock.New()
			require.NoError(t, err)
			defer db.Close()
			mock.ExpectQuery("SHOW INDEX FROM `dst`.`t`").WillReturnRows(sqlmock.NewRows(tc.headers)).RowsWillBeClosed()
			_, err = readCDCTargetKeys(t.Context(), db, &DbTableInfo{SinkDbName: "dst", SinkTblName: "t"}, true, classifyCDCTargetSQLError)
			require.ErrorContains(t, err, tc.want)
			retry, _ := ClassifyRetryableError(err)
			require.False(t, retry)
			require.NoError(t, mock.ExpectationsWereMet())
		})
	}
}

// Opt-in real MySQL 8 test. The DSN must identify a disposable database and
// grant PROCESS and table SELECT, DDL and DML privileges.
func TestCDCMySQLTargetKeyFenceIntegration(t *testing.T) {
	dsn := os.Getenv("MO_CDC_MYSQL_KEY_TEST_DSN")
	if dsn == "" {
		t.Skip("set MO_CDC_MYSQL_KEY_TEST_DSN to run the MySQL key fence integration")
	}
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	admin, err := sql.Open("mysql-mo", dsn)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, admin.Close()) })
	var database string
	require.NoError(t, admin.QueryRowContext(ctx, "SELECT DATABASE()").Scan(&database))
	require.NotEmpty(t, database)
	const name = "__mo_cdc_key_fence"
	target := quoteSQLIdentifier(database) + "." + quoteSQLIdentifier(name)
	exec := func(statement string) {
		_, err := admin.ExecContext(ctx, statement)
		require.NoError(t, err)
	}
	exec("CREATE TABLE " + target + " (id INT PRIMARY KEY, g INT) ENGINE=InnoDB")
	t.Cleanup(func() {
		_, err := admin.ExecContext(context.Background(), "DROP TABLE "+target)
		require.NoError(t, err)
	})
	def := &plan.TableDef{
		Cols:          []*plan.ColDef{{Name: "id", Typ: plan.Type{Id: int32(types.T_int32)}}, {Name: "g", Typ: plan.Type{Id: int32(types.T_int32)}, GeneratedCol: &plan.GeneratedCol{IsStored: true}}},
		Pkey:          &plan.PrimaryKeyDef{Names: []string{"id"}},
		Name2ColIndex: map[string]int32{"id": 0, "g": 1},
	}
	info := &DbTableInfo{SourceDbName: "src", SourceTblName: "t", SinkDbName: database, SinkTblName: name, TargetSinkType: CDCSinkType_MySQL}
	admission, err := admin.BeginTx(ctx, nil)
	require.NoError(t, err)
	defer admission.Rollback()
	info.TargetIdentity, err = guardedCDCTargetIdentity(ctx, admission, CDCSinkType_MySQL, database, name)
	require.NoError(t, err)
	require.NoError(t, verifyCDCTargetTableWithQuery(ctx, admission, info, def, CDCSinkType_MySQL))
	require.True(t, info.GenerationContract.ProjectionSensitive)
	require.NoError(t, admission.Rollback())

	// An ordinary index does not change the admitted conflict-key contract.
	exec("ALTER TABLE " + target + " ADD INDEX idx_g(g), ALGORITHM=INPLACE")
	db, err := sql.Open("mysql-mo", dsn)
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })
	executor := &Executor{conn: db, retryTimes: 1, retryDuration: time.Minute}
	executor.initRetryPolicy()
	executor.retryPolicy.Backoff = nil
	builder, err := NewCDCStatementBuilder(database, name, def, 4096, false, info.GenerationContract)
	require.NoError(t, err)
	ar := NewCdcActiveRoutine()
	sinker := NewMysqlSinker2(executor, 1, "task", info, nil, builder, ar)
	done := make(chan struct{})
	go func() { defer close(done); sinker.Run(ctx, ar) }()
	t.Cleanup(func() { sinker.Close(); cancel(); <-done })
	updater := newMockWatermarkUpdater()
	tm := NewTransactionManager(sinker, updater, 1, "task", "src", "t")
	from, mid, to := types.BuildTS(10, 0), types.BuildTS(20, 0), types.BuildTS(30, 0)
	updater.watermarks[updater.keyString(tm.watermarkKey)] = from
	mp := newBuilderTestMPool(t)
	send := func(id, g int32, start, end types.TS) {
		bat := batch.NewWithSize(2)
		bat.Vecs[0] = vector.NewVec(types.T_int32.ToType(), mp)
		bat.Vecs[1] = vector.NewVec(types.T_int32.ToType(), mp)
		require.NoError(t, vector.AppendFixed(bat.Vecs[0], id, false, mp))
		require.NoError(t, vector.AppendFixed(bat.Vecs[1], g, false, mp))
		bat.SetRowCount(1)
		sinker.sendCommand(NewInsertBatchCommand(bat, mp, start, end))
		sinker.SendDummy()
	}
	require.NoError(t, tm.BeginTransaction(ctx, from, mid))
	sinker.SendDummy()
	require.NoError(t, sinker.Error())
	// Even an online index change needs an exclusive metadata lock to
	// publish. The admitted DML transaction has not dispatched rows yet.
	ddl, err := admin.Conn(ctx)
	require.NoError(t, err)
	defer ddl.Close()
	_, err = ddl.ExecContext(ctx, "SET SESSION lock_wait_timeout=1")
	require.NoError(t, err)
	_, err = ddl.ExecContext(ctx, "ALTER TABLE "+target+" ADD UNIQUE INDEX uk_g(g), ALGORITHM=INPLACE")
	require.Error(t, err)
	var mysqlErr *mysql.MySQLError
	require.ErrorAs(t, err, &mysqlErr)
	require.EqualValues(t, 1205, mysqlErr.Number)
	send(1, 7, from, mid)
	require.NoError(t, sinker.Error())
	require.NoError(t, tm.CommitTransaction(ctx))
	require.Equal(t, mid, updater.watermarks[updater.keyString(tm.watermarkKey)])
	// Once the lock is released a key change may complete without changing
	// InnoDB identity. This must invalidate the earlier admission.
	_, err = ddl.ExecContext(ctx, "ALTER TABLE "+target+" ADD UNIQUE INDEX uk_g(g), ALGORITHM=INPLACE")
	require.NoError(t, err)
	guard, err := admin.BeginTx(ctx, nil)
	require.NoError(t, err)
	defer guard.Rollback()
	current, err := guardedCDCTargetIdentity(ctx, guard, CDCSinkType_MySQL, database, name)
	require.NoError(t, err)
	require.Equal(t, info.TargetIdentity, current, "online key DDL retains physical identity")
	require.NoError(t, guard.Rollback())
	updater.updateCalled = false
	beginErr := tm.BeginTransaction(ctx, mid, to)
	sinker.SendDummy()
	if beginErr == nil {
		beginErr = sinker.Error()
	}
	require.ErrorContains(t, beginErr, "changed key definition")
	require.False(t, IsRetryableConnectionError(beginErr))
	require.NoError(t, tm.EnsureCleanup(ctx))
	require.False(t, updater.updateCalled)
	require.Equal(t, mid, updater.watermarks[updater.keyString(tm.watermarkKey)])
	var count, id, g int
	require.NoError(t, admin.QueryRowContext(ctx, "SELECT COUNT(*), MIN(id), MIN(g) FROM "+target).Scan(&count, &id, &g))
	require.Equal(t, []int{1, 1, 7}, []int{count, id, g})
	t.Log("unchanged InnoDB identity; online DDL waited for transaction MDL; key drift rejected, committed row and watermark preserved")
}
