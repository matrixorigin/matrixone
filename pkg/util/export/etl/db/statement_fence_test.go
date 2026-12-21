// Copyright 2022 Matrix Origin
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

package db_holder

import (
	"errors"
	"fmt"
	"regexp"
	"testing"
	"time"

	"database/sql"
	"github.com/DATA-DOG/go-sqlmock"
	"github.com/matrixorigin/matrixone/pkg/util/export/table"
	"github.com/prashantv/gostub"
	"github.com/stretchr/testify/require"
)

func statementTestRow(id string) []string {
	row := make([]string, 31)
	row[0], row[4], row[13], row[16] = id, "42", "2026-01-01 12:00:00.000000", "Success"
	return row
}

func statementTestTable() *table.Table {
	columns := make([]table.Column, 31)
	for idx, name := range map[int]string{0: "statement_id", 4: "account_id", 8: "statement", 13: "request_at", 16: "status", 18: "error", 19: "exec_plan"} {
		columns[idx].Name = name
	}
	return &table.Table{Database: "system", Table: "statement_info", Columns: columns}
}

func expectStatementLock(mock sqlmock.Sqlmock, row []string, replay bool) {
	mock.ExpectBegin()
	mode := "write"
	if replay {
		mode = "replay"
	}
	mock.ExpectQuery(regexp.QuoteMeta(fmt.Sprintf("SELECT mo_ctl('cn','STATEMENTEXPORTLOCK','%d:%s')", statementFenceShard(row[0]), mode))).WillReturnRows(sqlmock.NewRows([]string{"lock"}).AddRow("OK"))
}

func expectStatementFence(mock sqlmock.Sqlmock, row []string, exists bool) {
	expectStatementLock(mock, row, true)
	mock.ExpectQuery(regexp.QuoteMeta("SELECT EXISTS(SELECT 1 FROM `system`.statement_info WHERE statement_id = ? AND status = ? AND request_at = ? AND account_id = ?)")).WithArgs(row[0], row[16], row[13], uint32(42)).WillReturnRows(sqlmock.NewRows([]string{"exists"}).AddRow(exists))
}

func TestStatementBatchCommitReplyLost(t *testing.T) {
	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	defer db.Close()
	row := statementTestRow("first")
	tbl := statementTestTable()
	load := "LOAD DATA INLINE"
	failure := errors.New("commit reply lost")
	expectStatementLock(mock, row, false)
	mock.ExpectExec(load).WillReturnResult(sqlmock.NewResult(0, 1))
	mock.ExpectCommit().WillReturnError(failure)
	require.ErrorIs(t, WriteStatementBatch(t.Context(), db, row, tbl.Columns, load), failure)
	// Retry via ETL: the original transaction actually committed.
	expectStatementFence(mock, row, true)
	mock.ExpectRollback()
	stub := gostub.Stub(&GetOrInitDBConn, func(bool, bool) (*sql.DB, error) { return db, nil })
	defer stub.Reset()
	_, err = WriteRowRecordsContext(t.Context(), [][]string{row}, tbl, time.Second)
	require.NoError(t, err)
	require.NoError(t, mock.ExpectationsWereMet())
}

func TestStatementMergeRollbackAndRetry(t *testing.T) {
	for _, mode := range []string{"load failure", "commit reply lost"} {
		t.Run(mode, func(t *testing.T) {
			db, mock, err := sqlmock.New()
			require.NoError(t, err)
			defer db.Close()
			tbl := statementTestTable()
			first, second := statementTestRow("first"), statementTestRow("second")
			stub := gostub.Stub(&GetOrInitDBConn, func(bool, bool) (*sql.DB, error) { return db, nil })
			defer stub.Reset()
			failure := errors.New("injected failure")
			expectStatementFence(mock, first, false)
			if mode == "load failure" {
				mock.ExpectExec("LOAD DATA INLINE").WillReturnError(failure)
				mock.ExpectRollback()
			} else {
				mock.ExpectExec("LOAD DATA INLINE").WillReturnResult(sqlmock.NewResult(0, 2))
				mock.ExpectCommit().WillReturnError(failure)
			}
			_, err = WriteRowRecordsContext(t.Context(), [][]string{first, second}, tbl, time.Second)
			require.ErrorIs(t, err, failure)
			expectStatementFence(mock, first, mode == "commit reply lost")
			if mode == "commit reply lost" {
				mock.ExpectRollback()
			} else {
				mock.ExpectExec("LOAD DATA INLINE").WillReturnResult(sqlmock.NewResult(0, 2))
				mock.ExpectCommit()
			}
			n, err := WriteRowRecordsContext(t.Context(), [][]string{first, second}, tbl, time.Second)
			require.NoError(t, err)
			require.Equal(t, 2, n)
			require.NoError(t, mock.ExpectationsWereMet())
		})
	}
}

func TestStatementFenceSharedShard(t *testing.T) {
	first := statementTestRow("a")
	var second []string
	for i := 0; ; i++ {
		id := fmt.Sprintf("b%d", i)
		if statementFenceShard(id) == statementFenceShard(first[0]) {
			second = statementTestRow(id)
			break
		}
	}
	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	defer db.Close()
	for _, row := range [][]string{first, second} {
		expectStatementLock(mock, row, false)
		mock.ExpectExec("LOAD DATA INLINE").WillReturnResult(sqlmock.NewResult(0, 1))
		mock.ExpectCommit()
		require.NoError(t, WriteStatementBatch(t.Context(), db, row, statementTestTable().Columns, "LOAD DATA INLINE"))
	}
	require.NoError(t, mock.ExpectationsWereMet())
}

func TestStatementWriteRowRecordsPreservesFallback(t *testing.T) {
	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	defer db.Close()
	row := statementTestRow("first")
	row[8] = "a'b\\c"
	original := append([]string(nil), row...)
	expectStatementLock(mock, row, false)
	failure := errors.New("load failed")
	mock.ExpectExec("LOAD DATA INLINE").WillReturnError(failure)
	mock.ExpectRollback()
	stub := gostub.Stub(&GetOrInitDBConn, func(bool, bool) (*sql.DB, error) { return db, nil })
	defer stub.Reset()
	oldBackOff := DBConnErrCount
	DBConnErrCount = NewReConnectionBackOff(time.Minute, DBConnRetryThreshold)
	defer func() { DBConnErrCount = oldBackOff }()
	_, err = WriteRowRecords([][]string{row}, statementTestTable(), time.Second)
	require.ErrorIs(t, err, failure)
	require.Equal(t, original, row)
	require.NoError(t, mock.ExpectationsWereMet())
}

func TestStatementFenceLockUnavailable(t *testing.T) {
	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	defer db.Close()
	failure := errors.New("lock unavailable")
	mock.ExpectBegin()
	mock.ExpectQuery("SELECT mo_ctl").WillReturnError(failure)
	mock.ExpectRollback()
	require.ErrorIs(t, WriteStatementBatch(t.Context(), db, statementTestRow("first"), statementTestTable().Columns, "LOAD DATA INLINE"), failure)
	require.NoError(t, mock.ExpectationsWereMet())
}

func TestStatementFenceUsesNamedIdentity(t *testing.T) {
	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	defer db.Close()
	columns := []table.Column{{Name: "status"}, {Name: "request_at"}, {Name: "statement_id"}, {Name: "account_id"}}
	row := []string{"Success", "2026-01-01 12:00:00.000000", "first", "42"}
	mock.ExpectBegin()
	mock.ExpectQuery(regexp.QuoteMeta(fmt.Sprintf("SELECT mo_ctl('cn','STATEMENTEXPORTLOCK','%d:write')", statementFenceShard("first")))).WillReturnRows(sqlmock.NewRows([]string{"lock"}).AddRow("OK"))
	mock.ExpectExec("LOAD DATA INLINE").WillReturnResult(sqlmock.NewResult(0, 1))
	mock.ExpectCommit()
	require.NoError(t, WriteStatementBatch(t.Context(), db, row, columns, "LOAD DATA INLINE"))
	require.NoError(t, mock.ExpectationsWereMet())
	_, err = statementRecordKey(row, []table.Column{{Name: "status"}, {Name: "request_at"}, {Name: "account_id"}, {Name: "account_id"}})
	require.Error(t, err)
	require.NotErrorIs(t, err, ErrIncompatibleStatementInfoRecord)
}
