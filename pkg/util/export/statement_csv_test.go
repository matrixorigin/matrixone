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
	"iter"
	"os"
	"path/filepath"
	"strings"
	"sync"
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
	local, err := fileservice.NewLocalETLFS("etl", root)
	require.NoError(t, err)
	// One storage slot: listings, input streams, archives and the deletion
	// must not overlap, both on the failed attempt and on the retry.
	fs := newBoundedFS(local, 1)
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
			require.NoError(t, merge.Main(t.Context()))
			_, err = fs.StatFile(t.Context(), file)
			require.True(t, moerr.IsMoErrCode(err, moerr.ErrFileNotFound))
		}
		require.Eventually(t, func() bool { return mock.ExpectationsWereMet() == nil }, time.Second, time.Millisecond)
		require.Zero(t, fs.inUse())
	}
	require.Equal(t, 1, fs.peak)
	archives, err := filepath.Glob(filepath.Join(root, file+".*.rejected"))
	require.NoError(t, err)
	require.Len(t, archives, 1)
}

// boundedFS admits a fixed number of storage operations, as the S3 slots do.
// An open read stream holds its slot until it is closed or a read fails. Like
// the AWS and MinIO readers, closing a stream drains its unread bytes; read
// counts every byte transferred per path, drained or not.
type boundedFS struct {
	fileservice.FileService
	slots chan struct{}
	peak  int
	read  map[string]int64
}

func newBoundedFS(fs fileservice.FileService, capacity int) *boundedFS {
	return &boundedFS{FileService: fs, slots: make(chan struct{}, capacity), read: map[string]int64{}}
}

func (b *boundedFS) acquire(ctx context.Context) error {
	select {
	case b.slots <- struct{}{}:
		b.peak = max(b.peak, len(b.slots))
		return nil
	case <-ctx.Done():
		return ctx.Err()
	case <-time.After(2 * time.Second):
		// Callers are sequential, so a slot that is still held is held by the caller.
		return moerr.NewInternalErrorNoCtx("storage capacity exhausted by nested operations")
	}
}

func (b *boundedFS) release() { <-b.slots }

func (b *boundedFS) inUse() int { return len(b.slots) }

type boundedStream struct {
	r       io.ReadCloser
	release func()
	count   func(int)
	done    bool
}

func (s *boundedStream) Read(p []byte) (int, error) {
	n, err := s.r.Read(p)
	s.count(n)
	if err != nil {
		s.done = true
		s.release()
	}
	return n, err
}

func (s *boundedStream) Close() error {
	if !s.done {
		n, _ := io.Copy(io.Discard, s.r)
		s.count(int(n))
	}
	s.release()
	return s.r.Close()
}

func (b *boundedFS) Read(ctx context.Context, vec *fileservice.IOVector) error {
	if err := b.acquire(ctx); err != nil {
		return err
	}
	if err := b.FileService.Read(ctx, vec); err != nil {
		b.release()
		return err
	}
	for _, e := range vec.Entries {
		if e.ReadCloserForRead != nil && *e.ReadCloserForRead != nil {
			path := vec.FilePath
			*e.ReadCloserForRead = &boundedStream{r: *e.ReadCloserForRead, release: sync.OnceFunc(b.release), count: func(n int) { b.read[path] += int64(n) }}
			return nil
		}
	}
	b.release()
	return nil
}

func (b *boundedFS) Write(ctx context.Context, vec fileservice.IOVector) error {
	if err := b.acquire(ctx); err != nil {
		return err
	}
	defer b.release()
	return b.FileService.Write(ctx, vec)
}

func (b *boundedFS) StatFile(ctx context.Context, path string) (*fileservice.DirEntry, error) {
	if err := b.acquire(ctx); err != nil {
		return nil, err
	}
	defer b.release()
	return b.FileService.StatFile(ctx, path)
}

func (b *boundedFS) Delete(ctx context.Context, paths ...string) error {
	if err := b.acquire(ctx); err != nil {
		return err
	}
	defer b.release()
	return b.FileService.Delete(ctx, paths...)
}

func (b *boundedFS) List(ctx context.Context, dir string) iter.Seq2[*fileservice.DirEntry, error] {
	return func(yield func(*fileservice.DirEntry, error) bool) {
		if err := b.acquire(ctx); err != nil {
			yield(nil, err)
			return
		}
		defer b.release()
		b.FileService.List(ctx, dir)(yield)
	}
}

// Recovery holds one storage resource at a time, so it progresses with a
// single slot both when archiving and when verifying archives on retry.
func TestStatementCSVRecoveryWithOneStorageSlot(t *testing.T) {
	cols := []table.Column{table.StringColumn("statement_id", ""), table.TextColumn("exec_plan", ""), table.TextColumn("error", "")}
	tbl := &table.Table{Database: "system", Table: "statement_info", Columns: cols}
	local, err := fileservice.NewLocalETLFS("etl", t.TempDir())
	require.NoError(t, err)
	fs := newBoundedFS(local, 1)
	encode := func(fields ...string) string {
		var buf bytes.Buffer
		w := csv.NewWriter(&buf)
		require.NoError(t, w.Write(fields))
		w.Flush()
		return buf.String()
	}
	plan := strings.Repeat("x", 10<<20)
	diag := strings.Repeat("é", 33000)
	good := []string{"ok", "{}", "fine"}
	// Each file ends with a recovered record so the reader also resumes at EOF.
	for name, records := range map[string][][]string{
		"budget.csv": {good, {"huge", plan, "e"}, {"inline", "{}", diag}, good, {"tail", plan, "e"}},
		"inline.csv": {good, {"inline", "{}", diag}},
	} {
		t.Run(name, func(t *testing.T) {
			var content string
			var want [][]string
			for _, r := range records {
				content += encode(r...)
				w := append([]string(nil), r...)
				if len(w[1]) > db_holder.StatementInfoTextLimit {
					w[1] = string(db_holder.StatementInfoPlanSummary(len(w[1])))
				}
				if len(w[2]) > db_holder.StatementInfoTextLimit {
					w[2] = db_holder.CapStatementInfoText(w[2], db_holder.StatementInfoTextLimit)
				}
				want = append(want, w)
			}
			require.NoError(t, fs.Write(t.Context(), fileservice.IOVector{FilePath: name, Entries: []fileservice.IOEntry{{Size: int64(len(content)), Data: []byte(content)}}}))
			for _, pass := range []string{"fresh", "retry"} {
				reader, err := newETLReader(t.Context(), "", tbl, fs, name, int64(len(content)), nil)
				require.NoError(t, err, pass)
				for _, w := range append(want, nil) {
					got, err := reader.ReadLine()
					require.NoError(t, err, pass)
					require.Equal(t, w, got, pass)
				}
				reader.Close()
				require.Zero(t, fs.inUse(), pass)
			}
			require.Equal(t, 1, fs.peak)
		})
	}
}

// Recovering several records in one file reads each source byte once, plus
// the bounded range of the first recovered record. Reopening the remaining
// object per record would read, or drain on close, the suffix every time.
func TestStatementCSVRecoveryReadsSourceOnce(t *testing.T) {
	cols := []table.Column{table.StringColumn("statement_id", ""), table.TextColumn("exec_plan", ""), table.TextColumn("error", "")}
	tbl := &table.Table{Database: "system", Table: "statement_info", Columns: cols}
	local, err := fileservice.NewLocalETLFS("etl", t.TempDir())
	require.NoError(t, err)
	fs := newBoundedFS(local, 1)
	encode := func(fields ...string) string {
		var buf bytes.Buffer
		w := csv.NewWriter(&buf)
		require.NoError(t, w.Write(fields))
		w.Flush()
		return buf.String()
	}
	diag := strings.Repeat("é", 33000)
	var content string
	const recovered = 12
	records := make([]string, 0, recovered)
	for i := range recovered {
		content += encode(fmt.Sprintf("ok%d", i), "{}", "fine")
		var record string
		if i == recovered/2 {
			// One record also exceeds the input budget.
			record = encode(fmt.Sprintf("huge%d", i), strings.Repeat("x", 10<<20), "e")
		} else {
			record = encode(fmt.Sprintf("diag%d", i), "{}", diag)
		}
		records = append(records, record)
		content += record
	}
	content += encode("last", "{}", "fine")
	const file = "multi.csv"
	require.NoError(t, fs.Write(t.Context(), fileservice.IOVector{FilePath: file, Entries: []fileservice.IOEntry{{Size: int64(len(content)), Data: []byte(content)}}}))
	var archived int64
	for _, r := range records {
		archived += int64(len(r))
	}
	for _, pass := range []string{"fresh", "retry"} {
		clear(fs.read)
		reader, err := newETLReader(t.Context(), "", tbl, fs, file, int64(len(content)), nil)
		require.NoError(t, err, pass)
		rows := 0
		for {
			row, err := reader.ReadLine()
			require.NoError(t, err, pass)
			if row == nil {
				break
			}
			rows++
		}
		reader.Close()
		require.Equal(t, 2*recovered+1, rows, pass)
		require.Zero(t, fs.inUse(), pass)
		// The first recovered record is re-read once from its start.
		require.LessOrEqual(t, fs.read[file], int64(len(content)+len(records[0])), pass)
		var archiveReads int64
		for path, n := range fs.read {
			if path != file {
				archiveReads += n
			}
		}
		if pass == "fresh" {
			require.Zero(t, archiveReads)
		} else {
			// Retry verifies each existing archive with one full read.
			require.Equal(t, archived, archiveReads)
		}
	}
	require.Equal(t, 1, fs.peak)
}

// latchedReader returns its data and its final error from one Read, so a
// bufio.Reader filling from it holds the error behind the buffered bytes.
type latchedReader struct {
	data []byte
	err  error
}

func (r *latchedReader) Read(p []byte) (int, error) {
	if len(r.data) == 0 {
		return 0, io.EOF
	}
	n := copy(p, r.data)
	r.data = r.data[n:]
	if len(r.data) == 0 && r.err != nil {
		return n, r.err
	}
	return n, nil
}

func (r *latchedReader) Close() error { return nil }

// Staging drains the buffered reader, so a read error that it latched behind
// buffered bytes fails the recovery instead of looking like a clean EOF.
func TestStatementCSVStagingPropagatesPendingReadError(t *testing.T) {
	cols := []table.Column{{Name: "statement_id"}, {Name: "statement"}}
	content := "id1,consumed-prefix\nid2,rest-of-object\n"
	const consumed = 6
	readErr := errors.New("connection reset mid-object")
	for _, tc := range []struct {
		name string
		err  error
	}{{"clean EOF", nil}, {"pending error", readErr}} {
		t.Run(tc.name, func(t *testing.T) {
			fs, err := fileservice.NewLocalETLFS("etl", t.TempDir())
			require.NoError(t, err)
			const file = "pending.csv"
			require.NoError(t, fs.Write(t.Context(), fileservice.IOVector{FilePath: file, Entries: []fileservice.IOEntry{{Size: int64(len(content)), Data: []byte(content)}}}))
			s := newContentReader(t.Context(), &latchedReader{data: []byte(content), err: tc.err})
			s.statement = &statementCSVRecovery{fs: fs, path: file, columns: cols}
			defer s.Close()
			// The whole object and its error arrive in one fill. The decoder
			// has consumed a prefix of the current record.
			_, err = s.buffer.Peek(1)
			require.NoError(t, err)
			_, err = s.buffer.Discard(consumed)
			require.NoError(t, err)
			end := int64(len("id1,consumed-prefix\n"))
			err = s.preserveDecoded(0, end)
			archive := fmt.Sprintf("%s.0-%d.rejected", file, end)
			if tc.err != nil {
				require.ErrorIs(t, err, readErr)
				_, err = s.ReadLine()
				require.ErrorIs(t, err, readErr)
				_, err = fs.StatFile(t.Context(), archive)
				require.True(t, moerr.IsMoErrCode(err, moerr.ErrFileNotFound))
				_, err = fs.StatFile(t.Context(), file)
				require.NoError(t, err)
				return
			}
			require.NoError(t, err)
			staged, err := io.ReadAll(io.NewSectionReader(s.staged, 0, int64(len(content))+1))
			require.NoError(t, err)
			require.Equal(t, content, string(staged))
			stored, err := fs.StatFile(t.Context(), archive)
			require.NoError(t, err)
			require.Equal(t, end, stored.Size)
			row, err := s.ReadLine()
			require.NoError(t, err)
			require.Equal(t, []string{"id2", "rest-of-object"}, row)
			row, err = s.ReadLine()
			require.NoError(t, err)
			require.Nil(t, row)
		})
	}
}
