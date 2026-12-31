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
	"context"
	"errors"
	"fmt"
	"regexp"
	"strings"
	"testing"
	"time"

	"database/sql"
	"github.com/DATA-DOG/go-sqlmock"
	"github.com/matrixorigin/matrixone/pkg/util/export/table"
	"github.com/prashantv/gostub"
	"github.com/stretchr/testify/require"
)

func statementTestRow(id string) []string {
	row := make([]string, 17)
	row[0], row[4], row[13], row[16] = id, "42", "2026-01-01 12:00:00.000000", "Success"
	return row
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
	tbl := &table.Table{Database: "system", Table: "statement_info"}
	load := "LOAD DATA INLINE"
	failure := errors.New("commit reply lost")
	expectStatementLock(mock, row, false)
	mock.ExpectExec(load).WillReturnResult(sqlmock.NewResult(0, 1))
	mock.ExpectCommit().WillReturnError(failure)
	require.ErrorIs(t, WriteStatementBatch(t.Context(), db, row, load), failure)
	// Retry via ETL: the original transaction actually committed.
	expectStatementFence(mock, row, true)
	mock.ExpectRollback()
	conn, err := db.Conn(t.Context())
	require.NoError(t, err)
	defer conn.Close()
	require.NoError(t, writeMergeFile(t.Context(), conn, tbl, row, func() ([]string, error) { t.Fatal("already committed file must not be read again"); return nil, nil }, 4096, 4096, time.Second))
	require.NoError(t, mock.ExpectationsWereMet())
}

func TestStatementMergeRollbackAndRetry(t *testing.T) {
	for _, mode := range []string{"chunk failure", "source failure", "cancel", "commit reply lost"} {
		t.Run(mode, func(t *testing.T) {
			db, mock, err := sqlmock.New()
			require.NoError(t, err)
			defer db.Close()
			conn, err := db.Conn(t.Context())
			require.NoError(t, err)
			defer conn.Close()
			tbl := &table.Table{Database: "system", Table: "statement_info"}
			first, second := statementTestRow("first"), statementTestRow("second")
			first[8], second[8] = strings.Repeat("x", 128), strings.Repeat("y", 128)
			failure := errors.New("injected failure")
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			cursor := 0
			next := func() ([]string, error) {
				cursor++
				if cursor == 1 {
					return second, nil
				}
				if mode == "source failure" {
					return nil, failure
				}
				if mode == "cancel" {
					cancel()
				}
				return nil, nil
			}
			expectStatementFence(mock, first, false)
			mock.ExpectExec("LOAD DATA INLINE").WillReturnResult(sqlmock.NewResult(0, 1))
			switch mode {
			case "chunk failure":
				mock.ExpectExec("LOAD DATA INLINE").WillReturnError(failure)
				mock.ExpectRollback()
			case "source failure", "cancel":
				mock.ExpectRollback()
			case "commit reply lost":
				mock.ExpectExec("LOAD DATA INLINE").WillReturnResult(sqlmock.NewResult(0, 1))
				mock.ExpectCommit().WillReturnError(failure)
			}
			err = writeMergeFile(ctx, conn, tbl, first, next, 1024, 330, time.Second)
			require.Error(t, err)
			// database/sql may close a canceled transaction's connection from
			// its rollback goroutine. Wait for rollback and retry on a new connection,
			// just as WriteMergeFile acquires a connection for each attempt.
			if mode == "cancel" {
				require.Eventually(t, func() bool { return mock.ExpectationsWereMet() == nil }, time.Second, time.Millisecond)
			} else {
				require.NoError(t, mock.ExpectationsWereMet())
			}
			retryDB, retryMock, err := sqlmock.New()
			require.NoError(t, err)
			defer retryDB.Close()
			retryConn, err := retryDB.Conn(t.Context())
			require.NoError(t, err)
			defer retryConn.Close()
			// The first row is absent unless the commit succeeded and only its
			// reply was lost.
			expectStatementFence(retryMock, first, mode == "commit reply lost")
			if mode == "commit reply lost" {
				retryMock.ExpectRollback()
			} else {
				retryMock.ExpectExec("LOAD DATA INLINE").WillReturnResult(sqlmock.NewResult(0, 1))
				retryMock.ExpectExec("LOAD DATA INLINE").WillReturnResult(sqlmock.NewResult(0, 1))
				retryMock.ExpectCommit()
			}
			cursor = 0
			require.NoError(t, writeMergeFile(t.Context(), retryConn, tbl, first, func() ([]string, error) {
				cursor++
				if cursor == 1 {
					return second, nil
				}
				return nil, nil
			}, 1024, 330, time.Second))
			require.NoError(t, retryMock.ExpectationsWereMet())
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
		require.NoError(t, WriteStatementBatch(t.Context(), db, row, "LOAD DATA INLINE"))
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
	_, err = WriteRowRecords([][]string{row}, &table.Table{Database: "system", Table: "statement_info"}, time.Second)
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
	require.ErrorIs(t, WriteStatementBatch(t.Context(), db, statementTestRow("first"), "LOAD DATA INLINE"), failure)
	require.NoError(t, mock.ExpectationsWereMet())
}

func TestStatementReplayWithArchivedFirstRow(t *testing.T) {
	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	defer db.Close()
	conn, err := db.Conn(t.Context())
	require.NoError(t, err)
	defer conn.Close()
	archived, first := statementTestRow("archived"), statementTestRow("importable")
	tbl := &table.Table{Database: "system", Table: "statement_info"}
	for _, committed := range []bool{false, true} {
		expectStatementLock(mock, archived, true)
		mock.ExpectQuery("SELECT EXISTS").WithArgs(first[0], first[16], first[13], uint32(42)).WillReturnRows(sqlmock.NewRows([]string{"exists"}).AddRow(committed))
		if committed {
			mock.ExpectRollback()
		} else {
			mock.ExpectExec("LOAD DATA INLINE").WillReturnResult(sqlmock.NewResult(0, 1))
			mock.ExpectCommit()
		}
		require.NoError(t, writeMergeFile(t.Context(), conn, tbl, first, func() ([]string, error) { return nil, nil }, 4096, 4096, time.Second, archived[0]))
	}
	require.NoError(t, mock.ExpectationsWereMet())
}
