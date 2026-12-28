// Copyright 2022 Matrix Origin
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

package export

import (
	"bufio"
	"context"
	"database/sql"
	"time"

	"bytes"
	"encoding/csv"
	"errors"
	"fmt"
	"github.com/DATA-DOG/go-sqlmock"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"testing/iotest"

	"github.com/matrixorigin/matrixone/pkg/fileservice"
	db_holder "github.com/matrixorigin/matrixone/pkg/util/export/etl/db"
	"github.com/matrixorigin/matrixone/pkg/util/export/table"
	"github.com/stretchr/testify/require"
)

func TestRecoverStatementCSV(t *testing.T) {
	const file = "sys/logs/2026/12/17/statement_info/sample.csv"
	cols := []table.Column{table.StringColumn("statement_id", ""), table.TextColumn("exec_plan", ""), table.TextColumn("error", "")}
	tbl := &table.Table{Database: "system", Table: "statement_info", Columns: cols}
	ctx := t.Context()
	root := t.TempDir()
	fs, err := fileservice.NewLocalETLFS("etl", root)
	require.NoError(t, err)
	plan := "{\n\"plan\":\"" + strings.Repeat("x", 10<<20) + "\"}"
	encode := func(fields ...string) string {
		var buf bytes.Buffer
		w := csv.NewWriter(&buf)
		require.NoError(t, w.Write(fields))
		w.Flush()
		require.NoError(t, w.Error())
		return buf.String()
	}
	good := encode("ok", "{}", "quoted,\n#still data")
	huge := encode("id", plan, "original error")
	prefix := "# comment with \"\r\n\r\n" + good
	smallOverflow := strings.Repeat("é", 33000)
	second := encode("id2", "{}", smallOverflow)
	content := prefix + huge + second + good
	require.NoError(t, fs.Write(ctx, fileservice.IOVector{FilePath: file, Entries: []fileservice.IOEntry{{Size: int64(len(content)), Data: []byte(content)}}}))
	read := func(t *testing.T) {
		reader, err := newETLReader(ctx, "", tbl, fs, file, int64(len(content)), nil)
		require.NoError(t, err)
		defer reader.Close()
		for _, want := range [][]string{{"ok", "{}", "quoted,\n#still data"}, {"id", string(db_holder.StatementInfoPlanSummary(len(plan))), "original error"}, {"id2", "{}", db_holder.CapStatementInfoText(smallOverflow, db_holder.StatementInfoTextLimit)}, {"ok", "{}", "quoted,\n#still data"}, nil} {
			got, err := reader.ReadLine()
			require.NoError(t, err)
			require.Equal(t, want, got)
		}
	}
	read(t)
	read(t) // A retry must reuse the same raw records.
	start := len(prefix)
	for _, record := range []string{huge, second} {
		archive := fmt.Sprintf("%s.%d-%d.rejected", file, start, start+len(record))
		require.False(t, isETLFile(archive))
		got, err := os.ReadFile(filepath.Join(root, archive))
		require.NoError(t, err)
		require.True(t, bytes.Equal(got, []byte(record)))
		start += len(record)
	}
	firstArchive := filepath.Join(root, fmt.Sprintf("%s.%d-%d.rejected", file, len(prefix), len(prefix)+len(huge)))
	f, err := os.OpenFile(firstArchive, os.O_WRONLY, 0)
	require.NoError(t, err)
	_, err = f.WriteAt([]byte("!"), 0)
	require.NoError(t, err)
	require.NoError(t, f.Close())
	reader, err := newETLReader(ctx, "", tbl, fs, file, int64(len(content)), nil)
	require.NoError(t, err)
	defer reader.Close()
	_, err = reader.ReadLine()
	require.NoError(t, err)
	_, err = reader.ReadLine()
	require.ErrorContains(t, err, "archive differs")
	_, err = fs.StatFile(ctx, file)
	require.NoError(t, err)
}

func TestLargeStatementCSVFraming(t *testing.T) {
	cols := []table.Column{{Name: "statement_id"}, {Name: "statement"}}
	for _, data := range []string{"id,\"line\r\n#still data\"\"tail\"\r\n", "id,\u3000\"x\ny\"\n", "id,unquoted\"quote", "id,\r", "id,\"end\"\"quote\"", "id,\"a\"x\nb\"\n"} {
		standard := csv.NewReader(strings.NewReader(data))
		standard.TrimLeadingSpace = true
		standard.LazyQuotes = true
		want, err := standard.Read()
		require.NoError(t, err)
		got, ok, err := readLargeStatementRow(bufio.NewReaderSize(strings.NewReader(data), 16), cols)
		require.NoError(t, err)
		require.True(t, ok, "%q", data)
		require.Equal(t, want, got)
	}
	input := "id,\"unfinished\nnext,line"
	_, ok, err := readLargeStatementRow(bufio.NewReader(strings.NewReader(input)), cols)
	require.NoError(t, err)
	require.False(t, ok)
	readErr := errors.New("object read failed")
	_, _, err = readLargeStatementRow(bufio.NewReader(io.MultiReader(strings.NewReader("id,\"x\""), iotest.ErrReader(readErr))), cols)
	require.ErrorIs(t, err, readErr)
}

func TestStatementCSVSkipsArchivedRows(t *testing.T) {
	fs, err := fileservice.NewLocalETLFS("etl", t.TempDir())
	require.NoError(t, err)
	cols := []table.Column{{Name: "statement_id"}, {Name: "other"}}
	tbl := &table.Table{Database: "system", Table: "statement_info", Columns: cols}
	const file = "unknown.csv"
	old := "original," + strings.Repeat("x", db_holder.StatementInfoTextLimit+1) + "\n"
	body := old + "wrong,width,here\n" + "next,ok\n" + "last,\"unterminated\n"
	require.NoError(t, fs.Write(t.Context(), fileservice.IOVector{FilePath: file, Entries: []fileservice.IOEntry{{Size: int64(len(body)), Data: []byte(body)}}}))
	reader, err := newETLReader(t.Context(), "", tbl, fs, file, int64(len(body)), nil)
	require.NoError(t, err)
	defer reader.Close()
	r := reader.(*ContentReader)
	r.recordLimit = 10
	row, err := r.ReadLine()
	require.NoError(t, err)
	require.Equal(t, []string{"next", "ok"}, row)
	require.Equal(t, "original", r.statement.firstArchivedID)
	row, err = r.ReadLine()
	require.NoError(t, err)
	require.Nil(t, row)
	var offset int
	for _, line := range []string{old, "wrong,width,here\n", "next,ok\n", "last,\"unterminated\n"} {
		end := offset + len(line)
		if line != "next,ok\n" {
			archive := fmt.Sprintf("%s.%d-%d.rejected", file, offset, end)
			stored, err := fs.StatFile(t.Context(), archive)
			require.NoError(t, err)
			require.Equal(t, int64(len(line)), stored.Size)
		}
		offset = end
	}
}

func TestMergeLargeStatementFile(t *testing.T) {
	root := t.TempDir()
	fs, err := fileservice.NewLocalETLFS("etl", root)
	require.NoError(t, err)
	const file = "sys/logs/2026/12/17/statement_info/run.csv"
	cols := make([]table.Column, 20)
	cols[19].Name = "exec_plan"
	tbl := &table.Table{Database: "system", Table: "statement_info", Columns: cols}
	plan := strings.Repeat("p", 10<<20)
	var data bytes.Buffer
	writer := csv.NewWriter(&data)
	for _, id := range []string{"before", "large", "after"} {
		row := make([]string, len(cols))
		row[0], row[4], row[13], row[16], row[19] = id, "0", "2026-12-17 00:00:00", "Success", "{}"
		if id == "large" {
			row[19] = plan
		}
		require.NoError(t, writer.Write(row))
	}
	writer.Flush()
	require.NoError(t, writer.Error())
	require.NoError(t, fs.Write(t.Context(), fileservice.IOVector{FilePath: file, Entries: []fileservice.IOEntry{{Size: int64(data.Len()), Data: data.Bytes()}}}))
	merge, err := NewMerge(t.Context(), "", WithFileService(fs), WithTable(tbl))
	require.NoError(t, err)
	defer merge.Stop()
	saved := db_holder.GetOrInitDBConn
	t.Cleanup(func() { db_holder.GetOrInitDBConn = saved })
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	for _, fail := range []bool{true, false} {
		db, mock, err := sqlmock.New(sqlmock.QueryMatcherOption(sqlmock.QueryMatcherFunc(func(want, got string) error {
			if want != "load" {
				return sqlmock.QueryMatcherRegexp.Match(want, got)
			}
			const prefix = "LOAD DATA INLINE FORMAT='csv', DATA='"
			const suffix = "' INTO TABLE system.statement_info FIELDS TERMINATED BY ','"
			csvText := strings.TrimSuffix(strings.TrimPrefix(got, prefix), suffix)
			rows, err := csv.NewReader(strings.NewReader(csvText)).ReadAll()
			if err != nil {
				return err
			}
			require.Len(t, rows, 3)
			require.Equal(t, []string{"before", "large", "after"}, []string{rows[0][0], rows[1][0], rows[2][0]})
			require.Equal(t, string(db_holder.StatementInfoPlanSummary(len(plan))), rows[1][19])
			if fail {
				cancel()
			}
			return nil
		})))
		require.NoError(t, err)
		defer db.Close()
		db_holder.GetOrInitDBConn = func(bool, bool) (*sql.DB, error) { return db, nil }
		mock.ExpectQuery("SELECT @@session.max_allowed_packet").WillReturnRows(sqlmock.NewRows([]string{"packet"}).AddRow(32 << 20))
		mock.ExpectBegin()
		mock.ExpectQuery("SELECT mo_ctl").WillReturnRows(sqlmock.NewRows([]string{"lock"}).AddRow("OK"))
		mock.ExpectQuery("SELECT EXISTS").WithArgs("before", "Success", "2026-12-17 00:00:00", uint32(0)).WillReturnRows(sqlmock.NewRows([]string{"exists"}).AddRow(false))
		if fail {
			mock.ExpectExec("load").WillReturnError(errors.New("transient failure"))
			mock.ExpectRollback()
			require.Error(t, merge.doMergeFiles(ctx, []*FileMeta{{FilePath: file}}))
			_, err = fs.StatFile(t.Context(), file)
			require.NoError(t, err)
		} else {
			mock.ExpectExec("load").WillReturnResult(sqlmock.NewResult(0, 3))
			mock.ExpectCommit()
			require.NoError(t, merge.doMergeFiles(t.Context(), []*FileMeta{{FilePath: file}}))
			_, err = fs.StatFile(t.Context(), file)
			require.True(t, moerr.IsMoErrCode(err, moerr.ErrFileNotFound))
		}
		require.Eventually(t, func() bool { return mock.ExpectationsWereMet() == nil }, time.Second, time.Millisecond)
	}
	archives, err := filepath.Glob(filepath.Join(root, file+".*.rejected"))
	require.NoError(t, err)
	require.Len(t, archives, 1)
}
