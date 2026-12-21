// Copyright 2024 Matrix Origin
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//	http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package etl

import (
	"bytes"
	"context"
	"database/sql"
	"regexp"
	"testing"
	"time"

	"github.com/DATA-DOG/go-sqlmock"
	"github.com/prashantv/gostub"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	db_holder "github.com/matrixorigin/matrixone/pkg/util/export/etl/db"
	"github.com/matrixorigin/matrixone/pkg/util/export/table"
)

var _ table.Flusher = (*dummyFlusher)(nil)

type dummyFlusher struct {
	buf *bytes.Buffer
}

func (f *dummyFlusher) FlushBuffer(buffer *bytes.Buffer) (int, error) {
	return f.buf.Write(buffer.Bytes())
}

func NewDummyFlusher() *dummyFlusher {
	return &dummyFlusher{buf: bytes.NewBuffer(make([]byte, 0, mpool.MB))}
}

func TestContentWriter_WriteRow_SqlFlushOK(t *testing.T) {
	ctx := context.TODO()
	db, mock, err := sqlmock.New()
	if err != nil {
		t.Fatalf("an error '%s' was not expected when opening a stub database connection", err)
	}
	defer db.Close()
	mock.ExpectExec(regexp.QuoteMeta(`LOAD DATA INLINE FORMAT='csv', DATA='str,1,1,1,0001-01-01 00:00:00.000000,"{""key"": ""value""}"
' INTO TABLE db_dummy.tbl_all_type_dummy FIELDS TERMINATED BY ','`)).WillReturnResult(sqlmock.NewResult(1, 1))
	db_holder.SetDBConn(db)

	item := dummyItem{
		strVal:      "str",
		int64Val:    1,
		float64Val:  1.0,
		uint64Val:   1,
		datetimeVal: time.Time{},
		jsonVal:     `{"key": "value"}`,
	}
	tbl := item.GetTable()

	flusher := NewDummyFlusher()
	writer := NewContentWriter(ctx, tbl, flusher)
	writer.SetBuffer(bytes.NewBuffer(nil), nil)

	row := tbl.GetRow(ctx)
	item.FillRow(ctx, row)
	writer.WriteRow(row)
	writer.FlushAndClose()

	require.Equal(t, "", flusher.buf.String())
}

func TestContentWriter_WriteRow_SqlFlushNotOK(t *testing.T) {
	ctx := context.TODO()
	db, mock, err := sqlmock.New()
	if err != nil {
		t.Fatalf("an error '%s' was not expected when opening a stub database connection", err)
	}
	defer db.Close()
	mock.ExpectExec(regexp.QuoteMeta(`LOAD DATA INLINE invalid sql`)).WillReturnResult(sqlmock.NewResult(1, 1))
	db_holder.SetDBConn(db)

	item := dummyItem{
		strVal:      "str",
		int64Val:    1,
		float64Val:  1.0,
		uint64Val:   1,
		datetimeVal: time.Time{},
		jsonVal:     `{"key": "value"}`,
	}
	tbl := item.GetTable()

	flusher := NewDummyFlusher()
	writer := NewContentWriter(ctx, tbl, flusher)
	writer.SetBuffer(bytes.NewBuffer(nil), nil)

	row := tbl.GetRow(ctx)
	item.FillRow(ctx, row)
	writer.WriteRow(row)
	writer.FlushAndClose()

	require.Equal(t, `str,1,1,1,0001-01-01 00:00:00.000000,"{""key"": ""value""}"
`,
		flusher.buf.String())
}

func TestContentWriter_FlushBuffer_SqlNotOK(t *testing.T) {
	ctx := context.TODO()
	db, mock, err := sqlmock.New()
	if err != nil {
		t.Fatalf("an error '%s' was not expected when opening a stub database connection", err)
	}
	defer db.Close()
	mock.ExpectExec(regexp.QuoteMeta(`LOAD DATA INLINE invalid sql`)).WillReturnResult(sqlmock.NewResult(1, 1))
	db_holder.SetDBConn(db)

	item := dummyItem{
		strVal:      "str",
		int64Val:    1,
		float64Val:  1.0,
		uint64Val:   1,
		datetimeVal: time.Time{},
		jsonVal:     `{"key": "value"}`,
	}
	tbl := item.GetTable()

	buf := bytes.NewBuffer(nil)
	buf.Write([]byte("hello world"))
	callbackDone := false
	callback := func(buf *bytes.Buffer) { callbackDone = true }

	flusher := NewDummyFlusher()
	writer := NewContentWriter(ctx, tbl, flusher)
	writer.SetBuffer(buf, callback)

	writer.FlushAndClose()

	require.Equal(t, `hello world`, flusher.buf.String())
	require.True(t, callbackDone)
}

func TestWriteRowRecords_WithBackoff(t *testing.T) {
	old := db_holder.DBConnErrCount
	defer func() {
		db_holder.DBConnErrCount = old
	}()

	db_holder.DBConnErrCount = db_holder.NewReConnectionBackOff(time.Hour, 0)
	db_holder.DBConnErrCount.Count()
	db, mock, err := sqlmock.New()
	if err != nil {
		t.Fatalf("an error '%s' was not expected when opening a stub database connection", err)
	}
	defer db.Close()
	mock.ExpectExec(regexp.QuoteMeta(`LOAD DATA INLINE FORMAT='csv', DATA='record1' INTO TABLE testDB.testTable FIELDS TERMINATED BY ','`)).
		WillReturnError(moerr.NewInternalErrorNoCtx("return_err"))

	newConn := false
	stubs := gostub.Stub(&db_holder.GetOrInitDBConn, func(forceNewConn bool, randomCN bool) (*sql.DB, error) {
		newConn = forceNewConn
		return db, nil
	})
	defer stubs.Reset()

	// call the function to test
	f := &SQLFlusher{
		database: "testDB",
		table:    "testTable",
	}
	buf := bytes.NewBufferString("record1")
	_, err = f.FlushBuffer(buf)
	assert.Error(t, err)
	if err := mock.ExpectationsWereMet(); err != nil {
		t.Errorf("there were unfulfilled expectations: %s", err)
	}

	require.True(t, newConn)
}

func TestSQLFlusher_ResetBackoffAfterSuccessfulFlush(t *testing.T) {
	old := db_holder.DBConnErrCount
	defer func() {
		db_holder.DBConnErrCount = old
	}()

	db_holder.DBConnErrCount = db_holder.NewReConnectionBackOff(time.Hour, 0)
	db_holder.DBConnErrCount.Count()

	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	defer db.Close()

	for i := 0; i < 3; i++ {
		mock.ExpectExec(regexp.QuoteMeta(`LOAD DATA INLINE FORMAT='csv', DATA='record1' INTO TABLE testDB.testTable FIELDS TERMINATED BY ','`)).
			WillReturnResult(sqlmock.NewResult(1, 1))
	}

	var forceNewConnFlags []bool
	stubs := gostub.Stub(&db_holder.GetOrInitDBConn, func(forceNewConn bool, randomCN bool) (*sql.DB, error) {
		forceNewConnFlags = append(forceNewConnFlags, forceNewConn)
		return db, nil
	})
	defer stubs.Reset()

	f := &SQLFlusher{
		database: "testDB",
		table:    "testTable",
	}
	for i := 0; i < 3; i++ {
		_, err = f.FlushBuffer(bytes.NewBufferString("record1"))
		require.NoError(t, err)
	}

	require.Equal(t, []bool{true, false, false}, forceNewConnFlags)
	require.NoError(t, mock.ExpectationsWereMet())
}

func TestSQLFlusher_EscapesInlineData(t *testing.T) {
	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	defer db.Close()

	mock.ExpectExec(regexp.QuoteMeta(`LOAD DATA INLINE FORMAT='csv', DATA='a''b\\c' INTO TABLE testDB.testTable FIELDS TERMINATED BY ','`)).
		WillReturnResult(sqlmock.NewResult(1, 1))

	stubs := gostub.Stub(&db_holder.GetOrInitDBConn, func(forceNewConn bool, randomCN bool) (*sql.DB, error) {
		return db, nil
	})
	defer stubs.Reset()

	f := &SQLFlusher{
		database: "testDB",
		table:    "testTable",
	}
	_, err = f.FlushBuffer(bytes.NewBufferString(`a'b\c`))
	require.NoError(t, err)
	require.NoError(t, mock.ExpectationsWereMet())
}

func TestSQLFlusherStatementFence(t *testing.T) {
	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	defer db.Close()
	stubs := gostub.Stub(&db_holder.GetOrInitDBConn, func(bool, bool) (*sql.DB, error) { return db, nil })
	defer stubs.Reset()
	row := "first,,,,42,,,,,,,,,2026-01-01 12:00:00.000000,,,Success\n"
	mock.ExpectBegin()
	mock.ExpectQuery("SELECT mo_ctl").WillReturnRows(sqlmock.NewRows([]string{"lock"}).AddRow("OK"))
	mock.ExpectExec("LOAD DATA INLINE").WillReturnResult(sqlmock.NewResult(0, 1))
	mock.ExpectCommit()
	f := NewSQLFlusher(&table.Table{Database: "system", Table: "statement_info"})
	_, err = f.FlushBuffer(bytes.NewBufferString(row))
	require.NoError(t, err)
	require.NoError(t, mock.ExpectationsWereMet())
}

func TestSQLFlusherStatementFenceRejectsEmptyOrMalformedBatch(t *testing.T) {
	for _, tc := range []struct {
		name    string
		input   string
		wantErr bool
	}{
		{"empty", "", false},
		{"malformed CSV", "\"unterminated", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			db, mock, err := sqlmock.New()
			require.NoError(t, err)
			defer db.Close()
			stubs := gostub.Stub(&db_holder.GetOrInitDBConn, func(bool, bool) (*sql.DB, error) { return db, nil })
			defer stubs.Reset()
			f := NewSQLFlusher(&table.Table{Database: "system", Table: "statement_info"})
			_, err = f.FlushBuffer(bytes.NewBufferString(tc.input))
			if tc.wantErr {
				require.Error(t, err)
			} else {
				require.NoError(t, err)
			}
			// Rejected or empty batches must never begin a transaction or LOAD.
			require.NoError(t, mock.ExpectationsWereMet())
		})
	}
}
