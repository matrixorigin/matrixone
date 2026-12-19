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
	"bytes"
	"context"
	"crypto/sha256"
	"database/sql"
	"database/sql/driver"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"path"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/DATA-DOG/go-sqlmock"
	"github.com/go-sql-driver/mysql"
	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/common/util"
	"github.com/matrixorigin/matrixone/pkg/fileservice"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/matrixorigin/matrixone/pkg/util/export/etl"
	dbholder "github.com/matrixorigin/matrixone/pkg/util/export/etl/db"
	"github.com/matrixorigin/matrixone/pkg/util/export/table"
	"github.com/matrixorigin/matrixone/pkg/util/metric/mometric"
	"github.com/matrixorigin/matrixone/pkg/util/toml"
)

const (
	insertReceipt = "insert into system_metrics.metric_batch_receipt (batch_id) select ? where not exists(select 1 from system_metrics.metric_batch_receipt where batch_id = ?)"
	selectReceipt = "select exists(select 1 from system_metrics.metric_batch_receipt where batch_id = ?)"
	sampleTime    = "2026-11-25 09:36:01.123456"
)

var commitUnknown = &mysql.MySQLError{Number: moerr.ErrTxnUnknown, Message: "txn commit status is unknown"}

func metricDeliveryDB(t *testing.T) sqlmock.Sqlmock {
	t.Helper()
	db, mock, err := sqlmock.New(sqlmock.MonitorPingsOption(true))
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })
	provider, backoff := dbholder.GetOrInitDBConn, dbholder.DBConnErrCount
	dbholder.GetOrInitDBConn = func(bool, bool) (*sql.DB, error) { return db, nil }
	dbholder.DBConnErrCount = dbholder.NewReConnectionBackOff(time.Minute, dbholder.DBConnRetryThreshold)
	db.SetMaxOpenConns(dbholder.MaxConnectionNumber)
	dbholder.SetDBConn(db)
	t.Cleanup(func() {
		dbholder.SetDBConn(nil)
		dbholder.GetOrInitDBConn, dbholder.DBConnErrCount = provider, backoff
		require.NoError(t, mock.ExpectationsWereMet())
	})
	return mock
}

func expectMetricLoad(mock sqlmock.Sqlmock, tbl *table.Table, id uuid.UUID, csv string, replay bool) {
	mock.ExpectExec("^START TRANSACTION$").WillReturnResult(sqlmock.NewResult(0, 0))
	mock.ExpectExec(regexp.QuoteMeta(insertReceipt)).WithArgs(id.String(), id.String()).WillReturnResult(sqlmock.NewResult(0, 1))
	if replay {
		expectMetricPacket(mock, 1<<20)
	} else if strings.ContainsRune(csv, '\\') {
		expectMetricSQLMode(mock)
	}
	expectMetricLoadSQL(mock, tbl, csv)
}

func expectMetricSQLMode(mock sqlmock.Sqlmock) {
	mock.ExpectQuery(regexp.QuoteMeta("SELECT @@session.sql_mode")).
		WillReturnRows(sqlmock.NewRows([]string{"mode"}).AddRow(""))
}

func expectMetricPacket(mock sqlmock.Sqlmock, limit int) {
	mock.ExpectQuery(regexp.QuoteMeta("SELECT @@session.max_allowed_packet, @@session.sql_mode")).
		WillReturnRows(sqlmock.NewRows([]string{"limit", "mode"}).AddRow(limit, ""))
}

func expectMetricCommit(mock sqlmock.Sqlmock) {
	mock.ExpectExec("^COMMIT$").WillReturnResult(sqlmock.NewResult(0, 0))
}

func expectMetricRollback(mock sqlmock.Sqlmock) {
	mock.ExpectExec("^ROLLBACK$").WillReturnResult(sqlmock.NewResult(0, 0))
}

func expectMetricLoadSQL(mock sqlmock.Sqlmock, tbl *table.Table, csv string) {
	escaped := strings.NewReplacer("\\", "\\\\", "'", "''").Replace(csv)
	query := "LOAD DATA INLINE FORMAT='csv', DATA='" + escaped + "' INTO TABLE " + tbl.GetIdentify() + " FIELDS TERMINATED BY ','"
	mock.ExpectExec(regexp.QuoteMeta(query)).WillReturnResult(sqlmock.NewResult(0, 1))
}

func expectCommittedReceipt(mock sqlmock.Sqlmock, id uuid.UUID) {
	mock.ExpectExec("^START TRANSACTION$").WillReturnResult(sqlmock.NewResult(0, 0))
	mock.ExpectExec(regexp.QuoteMeta(insertReceipt)).WithArgs(id.String(), id.String()).WillReturnError(&mysql.MySQLError{Number: moerr.ER_DUP_ENTRY})
	mock.ExpectExec("^ROLLBACK$").WillReturnResult(sqlmock.NewResult(0, 0))
	mock.ExpectQuery(regexp.QuoteMeta(selectReceipt)).WithArgs(id.String()).WillReturnRows(sqlmock.NewRows([]string{"exists"}).AddRow(true))
}

func TestMetricFallbackDelivery(t *testing.T) {
	for _, fixture := range []struct {
		tbl *table.Table
		csv string
	}{
		{mometric.SingleMetricTable, "m," + sampleTime + ",1,cn\\n1,CN,sys,0,\n" + "m," + sampleTime + ",1,tn-1,TN,tenant,1,select\n"},
		{mometric.SqlStatementCUTable, "sys," + sampleTime + ",1,cn-1,CN,internal_sql\n" + "sys," + sampleTime + ",1,cn-1,CN,external_sql\n"},
	} {
		for _, committed := range []bool{false, true} {
			name := "rolled_back"
			if committed {
				name = "committed"
			}
			t.Run(fixture.tbl.GetName()+"/"+name, func(t *testing.T) {
				ctx := context.Background()
				fs := testutil.NewFS(t)
				t.Cleanup(func() { fs.Close(ctx) })
				mock := metricDeliveryDB(t)
				id := uuid.New()
				file := table.MetricBatchPath("etl:sys/logs/metric-delivery.csv", id)
				tbl := fixture.tbl
				writer := etl.NewMetricContentWriter(ctx, tbl, etl.NewCSVWriter(ctx, etl.NewFSWriter(ctx, fs, etl.WithFilePath(file))), id, nil, nil, nil)
				writer.SetBuffer(bytes.NewBufferString(fixture.csv), nil)

				expectMetricLoad(mock, tbl, id, fixture.csv, false)
				if committed {
					mock.ExpectExec("^COMMIT$").WillReturnError(commitUnknown)
					expectMetricRollback(mock)
				} else {
					mock.ExpectExec("^COMMIT$").WillReturnError(&mysql.MySQLError{Number: 1213})
					expectMetricRollback(mock)
				}
				_, err := writer.FlushAndClose()
				require.NoError(t, err)
				info, err := fs.StatFile(ctx, file)
				require.NoError(t, err)
				m, err := NewMerge(ctx, "", WithFileService(fs), WithTable(tbl))
				require.NoError(t, err)
				t.Cleanup(m.Stop)

				if committed {
					expectCommittedReceipt(mock, id)
				} else {
					expectMetricLoad(mock, tbl, id, fixture.csv, true)
					expectMetricCommit(mock)
				}
				require.NoError(t, m.doMergeFiles(ctx, []*FileMeta{{FilePath: file, FileSize: info.Size}}))
				_, err = fs.StatFile(ctx, file)
				require.True(t, moerr.IsMoErrCode(err, moerr.ErrFileNotFound))
			})
		}
	}
}

type metricReceiptArgument struct {
	id uuid.UUID
}

func (arg *metricReceiptArgument) Match(value driver.Value) bool {
	raw, ok := value.(string)
	if !ok {
		return false
	}
	id, err := uuid.Parse(raw)
	if err != nil || id == uuid.Nil {
		return false
	}
	arg.id = id
	return true
}

func TestMetricFallbackWithLongNodeID(t *testing.T) {
	for _, backend := range []struct {
		name      string
		nodeBytes int
		diskCache bool
	}{
		{name: "local", nodeBytes: 200},
		{name: "s3_disk_cache", nodeBytes: 180, diskCache: true},
	} {
		node := strings.Repeat("c", backend.nodeBytes)
		for _, fixture := range []struct {
			tbl     *table.Table
			payload string
		}{
			{mometric.SingleMetricTable, "m," + sampleTime + ",1," + node + ",CN,sys,0,\n"},
			{mometric.SqlStatementCUTable, "sys," + sampleTime + ",1," + node + ",CN,internal_sql\n"},
		} {
			t.Run(backend.name+"/"+fixture.tbl.Table, func(t *testing.T) {
				ctx := t.Context()
				var fs fileservice.FileService
				var cache *fileservice.S3FS
				var cacheDir string
				var err error
				if backend.diskCache {
					cacheDir = t.TempDir()
					capacity := toml.ByteSize(16 * mpool.MB)
					cache, err = fileservice.NewS3FS(ctx,
						fileservice.ObjectStorageArguments{Name: "etl", Bucket: t.TempDir(), Endpoint: "disk"},
						fileservice.CacheConfig{DiskPath: &cacheDir, DiskCapacity: &capacity}, nil, false, true)
					fs = cache
				} else {
					fs, err = fileservice.NewLocalETLFS("etl", t.TempDir())
				}
				require.NoError(t, err)
				t.Cleanup(func() { fs.Close(context.Background()) })
				mock := metricDeliveryDB(t)
				receipt := &metricReceiptArgument{}
				mock.ExpectExec("^START TRANSACTION$").WillReturnResult(sqlmock.NewResult(0, 0))
				mock.ExpectExec(regexp.QuoteMeta(insertReceipt)).WithArgs(receipt, receipt).WillReturnResult(sqlmock.NewResult(0, 1))
				mock.ExpectExec("^LOAD DATA INLINE").WillReturnError(&mysql.MySQLError{Number: 1213})
				expectMetricRollback(mock)

				now := time.Unix(1795599361, 0)
				writer := GetWriterFactory(fs, node, "CN", true).GetRowWriter(ctx, "sys", fixture.tbl, now)
				writer.(table.BufferSettable).SetBuffer(bytes.NewBufferString(fixture.payload), nil)
				_, err = writer.FlushAndClose()
				require.NoError(t, err)

				dir := fixture.tbl.PathBuilder.Build("sys", table.MergeLogTypeLogs, now, fixture.tbl.Database, fixture.tbl.Table)
				filePaths := make([]string, 0, 1)
				for file, err := range fs.List(ctx, dir) {
					require.NoError(t, err)
					require.False(t, file.IsDir)
					require.LessOrEqual(t, len(file.Name), 245)
					filePath := path.Join(dir, file.Name)
					id, ok := table.MetricBatchID(filePath)
					require.True(t, ok)
					require.Equal(t, receipt.id, id)
					parsed, err := fixture.tbl.PathBuilder.ParsePath(ctx, filePath)
					require.NoError(t, err)
					require.Equal(t, fixture.tbl.Table, parsed.Table())
					filePaths = append(filePaths, filePath)
				}
				require.Len(t, filePaths, 1)
				var cacheFiles []string
				if cache != nil {
					cache.FlushCache(ctx)
					// Match the object path independently of the cache range prefix.
					relative := "*" + filepath.FromSlash(filePaths[0]) + ".mofscache"
					cacheFiles, err = filepath.Glob(filepath.Join(cacheDir, "*", relative))
					require.NoError(t, err)
					require.Len(t, cacheFiles, 1, "the CSV must be present in the disk cache before replay")
				}
				expectSequencedMetricLoad(mock, fixture.tbl, receipt.id, fixture.payload)
				expectMetricCommit(mock)
				expectMetricReceiptRetirement(mock, receipt.id)
				expectMetricCommit(mock)
				merge, err := NewMerge(ctx, "", WithFileService(fs), WithTable(fixture.tbl))
				require.NoError(t, err)
				t.Cleanup(merge.Stop)
				require.NoError(t, merge.mergeMetricFile(ctx, filePaths[0]))
				_, err = fs.StatFile(ctx, filePaths[0])
				require.True(t, moerr.IsMoErrCode(err, moerr.ErrFileNotFound))
				if cache != nil {
					// Disk cache deletion queues physical removal.
					cache.FlushCache(ctx)
					require.NoFileExists(t, cacheFiles[0])
				}
			})
		}
	}
}

const metricFileFenceSQL = "insert into system_metrics.metric_file_progress (publisher_id, first_seq, last_seq) values (?, ?, 0) on duplicate key update revision = 1-revision"

func expectMetricFileProgress(mock sqlmock.Sqlmock, last int) {
	mock.ExpectExec("^START TRANSACTION$").WillReturnResult(sqlmock.NewResult(0, 0))
	mock.ExpectExec(regexp.QuoteMeta(metricFileFenceSQL)).WithArgs(sqlmock.AnyArg(), 0).WillReturnResult(sqlmock.NewResult(0, 1))
	mock.ExpectQuery("select first_seq, last_seq").WithArgs(sqlmock.AnyArg(), 1).
		WillReturnRows(sqlmock.NewRows([]string{"first_seq", "last_seq"}).AddRow(0, last))
}

func expectSequencedMetricLoad(mock sqlmock.Sqlmock, tbl *table.Table, id uuid.UUID, payload string) {
	expectMetricFileProgress(mock, 0)
	mock.ExpectExec(regexp.QuoteMeta(insertReceipt)).WithArgs(id.String(), id.String()).WillReturnResult(sqlmock.NewResult(0, 1))
	expectMetricPacket(mock, 1<<20)
	expectMetricLoadSQL(mock, tbl, payload)
	mock.ExpectQuery("select last_seq").WithArgs(sqlmock.AnyArg(), 2).WillReturnRows(sqlmock.NewRows([]string{"last_seq"}))
	mock.ExpectExec("update system_metrics.metric_file_progress").WithArgs(1, sqlmock.AnyArg(), 0).WillReturnResult(sqlmock.NewResult(0, 1))
}

func expectMetricReceiptRetirement(mock sqlmock.Sqlmock, id uuid.UUID) {
	mock.ExpectExec("^START TRANSACTION$").WillReturnResult(sqlmock.NewResult(0, 0))
	mock.ExpectExec(regexp.QuoteMeta(metricFileFenceSQL)).WithArgs(sqlmock.AnyArg(), -1).WillReturnResult(sqlmock.NewResult(0, 1))
	mock.ExpectExec("delete from system_metrics.metric_batch_receipt").WithArgs(id.String()).WillReturnResult(sqlmock.NewResult(0, 1))
}

func TestMetricFallbackFitsMinIOObjectKey(t *testing.T) {
	ctx := t.Context()
	uploads := make(chan string, 2)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.Method {
		case http.MethodHead:
			w.WriteHeader(http.StatusNotFound)
		case http.MethodPut:
			_, _ = io.Copy(io.Discard, r.Body)
			w.Header().Set("ETag", `"d41d8cd98f00b204e9800998ecf8427e"`)
			uploads <- strings.TrimPrefix(r.URL.Path, "/test-bucket/")
		default:
			w.WriteHeader(http.StatusMethodNotAllowed)
		}
	}))
	t.Cleanup(server.Close)

	prefix := strings.TrimSuffix(strings.Repeat(strings.Repeat("p", 229)+"/", 4), "/")
	fs, err := fileservice.NewS3FS(ctx, fileservice.ObjectStorageArguments{
		Name: "etl", IsMinio: true, Endpoint: server.URL, Bucket: "test-bucket",
		Region: "us-east-1", NoBucketValidation: true, KeyPrefix: prefix, KeyID: "dummy", KeySecret: "dummy",
	}, fileservice.CacheConfig{}, nil, true, true)
	require.NoError(t, err)
	t.Cleanup(func() { fs.Close(context.Background()) })

	const node = "1328de0e-9fcf-484c-92fe-8efaf31113aa"
	now := time.Unix(1795599361, 0)
	mock := metricDeliveryDB(t)
	for _, tbl := range []*table.Table{mometric.SingleMetricTable, mometric.SqlStatementCUTable} {
		receipt := &metricReceiptArgument{}
		mock.ExpectExec("^START TRANSACTION$").WillReturnResult(sqlmock.NewResult(0, 0))
		mock.ExpectExec(regexp.QuoteMeta(insertReceipt)).WithArgs(receipt, receipt).WillReturnResult(sqlmock.NewResult(0, 1))
		mock.ExpectExec("^LOAD DATA INLINE").WillReturnError(&mysql.MySQLError{Number: 1213})
		expectMetricRollback(mock)

		writer := GetWriterFactory(fs, node, "CN", true).GetRowWriter(ctx, "sys", tbl, now)
		writer.(table.BufferSettable).SetBuffer(bytes.NewBufferString("fallback payload\n"), nil)
		_, err := writer.FlushAndClose()
		require.NoError(t, err)
		select {
		case key := <-uploads:
			require.Equal(t, path.Join(prefix, table.SequencedMetricBatchLogPath("sys", tbl, now, receipt.id)), key)
			require.LessOrEqual(t, len(key), 1024)
		default:
			t.Fatal("successful flush did not upload a fallback object")
		}
	}
}

type cancelAfterMetricRead struct {
	fileservice.FileService
	cancel context.CancelFunc
}

func (fs *cancelAfterMetricRead) Read(_ context.Context, vec *fileservice.IOVector) error {
	vec.Entries[0].Data = []byte("invalid CSV row\n")
	fs.cancel()
	return nil
}

func TestMetricMergeStopsAfterReadCancellation(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	fs := &cancelAfterMetricRead{FileService: testutil.NewFS(t), cancel: cancel}
	t.Cleanup(func() { fs.Close(context.Background()) })
	merge, err := NewMerge(ctx, "", WithFileService(fs), WithTable(mometric.SingleMetricTable))
	require.NoError(t, err)
	t.Cleanup(merge.Stop)
	err = merge.mergeMetricFile(ctx, table.MetricBatchPath("pending.csv", uuid.New()))
	require.ErrorIs(t, err, context.Canceled)
}

func TestMetricMergeRecoversCommitAndDeleteFailures(t *testing.T) {
	ctx := context.Background()
	fs := testutil.NewFS(t)
	t.Cleanup(func() { fs.Close(ctx) })
	mock := metricDeliveryDB(t)
	tbl := mometric.SingleMetricTable
	id := uuid.New()
	file := "etl:" + table.SequencedMetricBatchLogPath("sys", tbl, time.Now(), id)
	payload := "m," + sampleTime + ",1,cn-1,CN,sys,0,\n"
	fileWriter := &metricFileWriter{ctx: ctx, fs: fs, path: file, publisher: newMetricPublisher(false)}
	_, err := fileWriter.WriteString(payload)
	require.NoError(t, err)
	wrapped := &failMetricFileDelete{FileService: fs}
	wrapped.fail.Store(true)
	merge, err := NewMerge(ctx, "", WithTable(tbl), WithFileService(wrapped))
	require.NoError(t, err)
	t.Cleanup(merge.Stop)
	expectSequencedMetricLoad(mock, tbl, id, payload)
	mock.ExpectExec("^COMMIT$").WillReturnError(commitUnknown)
	expectMetricRollback(mock)
	require.ErrorIs(t, merge.mergeMetricFile(ctx, file), commitUnknown)
	_, err = fs.StatFile(ctx, file)
	require.NoError(t, err)

	// A fresh transaction sees that replay committed. The retirement
	// COMMIT can also be ambiguous and must keep the source for retry.
	expectMetricFileProgress(mock, 1)
	expectMetricCommit(mock)
	expectMetricReceiptRetirement(mock, id)
	mock.ExpectExec("^COMMIT$").WillReturnError(commitUnknown)
	expectMetricRollback(mock)
	require.ErrorIs(t, merge.mergeMetricFile(ctx, file), commitUnknown)
	_, err = fs.StatFile(ctx, file)
	require.NoError(t, err)

	expectMetricFileProgress(mock, 1)
	expectMetricCommit(mock)
	expectMetricReceiptRetirement(mock, id)
	expectMetricCommit(mock)
	require.Error(t, merge.mergeMetricFile(ctx, file))
	_, err = fs.StatFile(ctx, file)
	require.NoError(t, err)

	// Start another merger with no remembered in-memory information.
	next, err := NewMerge(ctx, "", WithTable(tbl), WithFileService(wrapped))
	require.NoError(t, err)
	t.Cleanup(next.Stop)
	expectMetricFileProgress(mock, 1)
	expectMetricCommit(mock)
	expectMetricReceiptRetirement(mock, id)
	expectMetricCommit(mock)
	require.NoError(t, next.mergeMetricFile(ctx, file))
	_, err = fs.StatFile(ctx, file)
	require.True(t, moerr.IsMoErrCode(err, moerr.ErrFileNotFound))
}

func TestMetricReplayChunksRollBackTogether(t *testing.T) {
	ctx := context.Background()
	fs := testutil.NewFS(t)
	t.Cleanup(func() { fs.Close(ctx) })
	mock := metricDeliveryDB(t)
	tbl := mometric.SqlStatementCUTable
	id := uuid.New()
	file := table.MetricBatchPath("etl:sys/logs/chunks.csv", id)
	// A record has an embedded newline and extra SQL escaping. Its
	// encoded length, rather than its line length, controls the split.
	first := "sys," + sampleTime + ",1,\"cn'\\\nnode\",CN,internal_sql\n"
	second := "sys," + sampleTime + ",2,cn,CN,external_sql\n"
	payload := first + second
	require.NoError(t, fs.Write(ctx, fileservice.IOVector{
		FilePath: file, Entries: []fileservice.IOEntry{{Size: int64(len(payload)), Data: []byte(payload)}},
	}))
	merge, err := NewMerge(ctx, "", WithTable(tbl), WithFileService(fs))
	require.NoError(t, err)
	t.Cleanup(merge.Stop)

	expectBegin := func() {
		mock.ExpectExec("^START TRANSACTION$").WillReturnResult(sqlmock.NewResult(0, 0))
		mock.ExpectExec(regexp.QuoteMeta(insertReceipt)).WithArgs(id.String(), id.String()).WillReturnResult(sqlmock.NewResult(0, 1))
		expectMetricPacket(mock, 195)
		expectMetricLoadSQL(mock, tbl, first)
	}
	chunkErr := &mysql.MySQLError{Number: 1213}
	expectBegin()
	mock.ExpectExec("LOAD DATA INLINE.*external_sql").WillReturnError(chunkErr)
	expectMetricRollback(mock)
	require.ErrorIs(t, merge.mergeMetricFile(ctx, file), chunkErr)
	_, err = fs.StatFile(ctx, file)
	require.NoError(t, err)

	expectBegin()
	expectMetricLoadSQL(mock, tbl, second)
	expectMetricCommit(mock)
	require.NoError(t, merge.mergeMetricFile(ctx, file))
	_, err = fs.StatFile(ctx, file)
	require.True(t, moerr.IsMoErrCode(err, moerr.ErrFileNotFound))
}

func TestMetricReplayFitsPacketWithoutBackslashEscapes(t *testing.T) {
	mock := metricDeliveryDB(t)
	tbl := mometric.SingleMetricTable
	id := uuid.New()
	row := "m," + sampleTime + ",1,cn" + strings.Repeat("\\x", 30) + ",CN,sys,0,select\n"
	query := "LOAD DATA INLINE FORMAT='csv', DATA='" + row + "' INTO TABLE " + tbl.GetIdentify() + " FIELDS TERMINATED BY ','"
	mock.ExpectExec("^START TRANSACTION$").WillReturnResult(sqlmock.NewResult(0, 0))
	mock.ExpectExec(regexp.QuoteMeta(insertReceipt)).WithArgs(id.String(), id.String()).WillReturnResult(sqlmock.NewResult(0, 1))
	mock.ExpectQuery(regexp.QuoteMeta("SELECT @@session.max_allowed_packet, @@session.sql_mode")).
		WillReturnRows(sqlmock.NewRows([]string{"limit", "mode"}).AddRow(len(query)+2, "NO_BACKSLASH_ESCAPES"))
	mock.ExpectExec(regexp.QuoteMeta(query)).WillReturnResult(sqlmock.NewResult(0, 1))
	expectMetricCommit(mock)

	require.NoError(t, etl.ReplayMetricBatch(t.Context(), tbl, []byte(row), id))
}

func TestMetricReplayRenewsDeadlinePerLoad(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		mock := metricDeliveryDB(t)
		tbl := mometric.SqlStatementCUTable
		id := uuid.New()
		row := "sys," + sampleTime + ",1,cn,CN,internal_sql\n"
		mock.ExpectExec("^START TRANSACTION$").WillReturnResult(sqlmock.NewResult(0, 0))
		mock.ExpectExec(regexp.QuoteMeta(insertReceipt)).WithArgs(id.String(), id.String()).WillReturnResult(sqlmock.NewResult(0, 1))
		expectMetricPacket(mock, 185)
		for range 3 {
			mock.ExpectExec(regexp.QuoteMeta("LOAD DATA INLINE FORMAT='csv', DATA='" + row + "' INTO TABLE system_metrics.sql_statement_cu FIELDS TERMINATED BY ','")).
				WillDelayFor(4 * time.Second).WillReturnResult(sqlmock.NewResult(0, 1))
		}
		expectMetricCommit(mock)

		mock.MatchExpectationsInOrder(false)
		mock.ExpectExec("^SELECT 1$").WillReturnResult(sqlmock.NewResult(0, 0))
		start := time.Now()
		done := make(chan error, 1)
		go func() {
			done <- etl.ReplayMetricBatch(t.Context(), tbl, []byte(strings.Repeat(row, 3)), id)
		}()
		synctest.Wait()

		// A second importer waits outside the pool and can be canceled there.
		ctx, cancel := context.WithCancel(t.Context())
		go cancel()
		require.ErrorIs(t, etl.ReplayMetricBatch(ctx, tbl, []byte(row), uuid.New()), context.Canceled)
		db, err := dbholder.GetOrInitMetricDBConn(t.Context())
		require.NoError(t, err)
		require.NoError(t, dbholder.WithMetricBatchTimeout(t.Context(), func(ctx context.Context) error {
			_, err := db.ExecContext(ctx, "SELECT 1")
			return err
		}))
		require.NoError(t, <-done)
		require.Equal(t, 12*time.Second, time.Since(start))
	})
}

func TestMetricReplayReselectsAfterConnectionError(t *testing.T) {
	mock := metricDeliveryDB(t)
	dbholder.SetSQLWriterDBUser("test", "test")
	address := dbholder.GetSQLWriterDBAddressFunc()
	t.Cleanup(func() { dbholder.SetSQLWriterDBAddressFunc(address) })
	reselected := errors.New("CN selection attempted")
	dbholder.SetSQLWriterDBAddressFunc(func(_ context.Context, random bool) (string, error) {
		require.True(t, random)
		return "", reselected
	})
	id := uuid.New()
	tbl := mometric.SingleMetricTable
	payload := []byte("m," + sampleTime + ",1,cn-1,CN,sys,0,\n")
	mock.ExpectExec("^START TRANSACTION$").WillReturnError(mysql.ErrInvalidConn)
	mock.ExpectClose()
	require.ErrorIs(t, etl.ReplayMetricBatch(t.Context(), tbl, payload, id), mysql.ErrInvalidConn)

	// Reproduce the state of a lone file after the normal retry window.
	dbholder.DBConnErrCount.Reset()
	require.ErrorIs(t, etl.ReplayMetricBatch(t.Context(), tbl, payload, id), reselected)
}

func TestMetricReplayReselectsAfterCNRefusal(t *testing.T) {
	for _, failure := range []struct {
		name string
		code uint16
	}{
		{"new_txn_during_restart", moerr.ErrNewTxnInCNRollingRestart},
		{"retry_after_restart", moerr.ErrRetryForCNRollingRestart},
		{"server_shutdown", moerr.ER_SERVER_SHUTDOWN},
	} {
		t.Run(failure.name, func(t *testing.T) {
			mock := metricDeliveryDB(t)
			dbholder.SetSQLWriterDBUser("test", "test")
			address := dbholder.GetSQLWriterDBAddressFunc()
			t.Cleanup(func() { dbholder.SetSQLWriterDBAddressFunc(address) })
			reselected := errors.New("CN selection attempted")
			dbholder.SetSQLWriterDBAddressFunc(func(_ context.Context, random bool) (string, error) {
				require.True(t, random)
				return "", reselected
			})
			id := uuid.New()
			tbl := mometric.SingleMetricTable
			payload := []byte("m," + sampleTime + ",1,cn-1,CN,sys,0,\n")
			restart := &mysql.MySQLError{Number: failure.code}
			mock.ExpectExec("^START TRANSACTION$").WillReturnResult(sqlmock.NewResult(0, 0))
			mock.ExpectExec(regexp.QuoteMeta(insertReceipt)).WithArgs(id.String(), id.String()).WillReturnError(restart)
			expectMetricRollback(mock)
			require.ErrorIs(t, etl.ReplayMetricBatch(t.Context(), tbl, payload, id), restart)

			dbholder.DBConnErrCount.Reset()
			require.ErrorIs(t, etl.ReplayMetricBatch(t.Context(), tbl, payload, id), reselected)
		})
	}
}

func TestMetricReplayCanceledDuringCommitRetainsFile(t *testing.T) {
	ctx := context.Background()
	fs := testutil.NewFS(t)
	t.Cleanup(func() { fs.Close(ctx) })
	mock := metricDeliveryDB(t)
	tbl := mometric.SingleMetricTable
	id := uuid.New()
	file := table.MetricBatchPath("etl:sys/logs/cancel-commit.csv", id)
	payload := "m," + sampleTime + ",1,cn-1,CN,sys,0,\n"
	require.NoError(t, fs.Write(ctx, fileservice.IOVector{
		FilePath: file, Entries: []fileservice.IOEntry{{Size: int64(len(payload)), Data: []byte(payload)}},
	}))
	merge, err := NewMerge(ctx, "", WithTable(tbl), WithFileService(fs))
	require.NoError(t, err)
	t.Cleanup(merge.Stop)

	expectMetricLoad(mock, tbl, id, payload, true)
	mock.ExpectExec("^COMMIT$").WillDelayFor(10 * time.Second).WillReturnResult(sqlmock.NewResult(0, 0))
	mock.ExpectClose()
	start := time.Now()
	taskCtx, cancel := context.WithTimeout(ctx, 300*time.Millisecond)
	defer cancel()
	require.Error(t, merge.mergeMetricFile(taskCtx, file))
	require.ErrorIs(t, taskCtx.Err(), context.DeadlineExceeded)
	require.Less(t, time.Since(start), 5*time.Second)
	_, err = fs.StatFile(ctx, file)
	require.NoError(t, err)
}

func TestMetricMergeDeliversTAE(t *testing.T) {
	ctx := context.Background()
	fs := testutil.NewFS(t)
	t.Cleanup(func() { fs.Close(ctx) })
	mock := metricDeliveryDB(t)
	tbl := mometric.SqlStatementCUTable
	file := "etl:sys/logs/2026/11/25/sql_statement_cu/1795599361_cn_CN_111111111.tae"
	writer := etl.NewTAEWriter(ctx, tbl, mpool.MustNewZero(), file, fs)
	require.NoError(t, writer.WriteStrings([]string{"sys", sampleTime, "1", "cn", "CN", "internal_sql"}))
	_, err := writer.FlushAndClose()
	require.NoError(t, err)
	info, err := fs.StatFile(ctx, file)
	require.NoError(t, err)
	merge, err := NewMerge(ctx, "", WithTable(tbl), WithFileService(fs))
	require.NoError(t, err)
	t.Cleanup(merge.Stop)

	mock.ExpectPing()
	mock.ExpectExec(regexp.QuoteMeta("LOAD DATA INLINE FORMAT='csv', DATA='sys," + sampleTime + ",1.000000,cn,CN,internal_sql\n' INTO TABLE system_metrics.sql_statement_cu FIELDS TERMINATED BY ','")).
		WillReturnResult(sqlmock.NewResult(0, 1))
	require.NoError(t, merge.doMergeFiles(ctx, []*FileMeta{{FilePath: file, FileSize: info.Size}}))
	_, err = fs.StatFile(ctx, file)
	require.True(t, moerr.IsMoErrCode(err, moerr.ErrFileNotFound))
}

type failMetricFileDelete struct {
	fileservice.FileService
	fail atomic.Bool
}

func (fs *failMetricFileDelete) Delete(ctx context.Context, files ...string) error {
	if fs.fail.Swap(false) {
		return moerr.NewInternalError(ctx, "file deletion failed")
	}
	return fs.FileService.Delete(ctx, files...)
}

func TestMetricMergePreservesIncompatibleFiles(t *testing.T) {
	ctx := context.Background()
	fs := testutil.NewFS(t)
	t.Cleanup(func() { fs.Close(ctx) })
	mock := metricDeliveryDB(t)
	tbl := mometric.SingleMetricTable
	valid := "m," + sampleTime + ",1,cn-1,CN,sys,0,\n"
	goodID := uuid.New()
	group := make([]*FileMeta, 0, 4)
	for _, fixture := range []struct{ file, payload string }{
		{"etl:sys/logs/legacy.csv", valid},
		{table.MetricBatchPath("etl:sys/logs/truncated.csv", uuid.New()), valid + "m,missing fields\n"},
		{table.MetricBatchPath("etl:sys/logs/invalid.csv", uuid.New()), "m,bad-timestamp,1,cn-1,CN,sys,0,\n"},
		{table.MetricBatchPath("etl:sys/logs/good.csv", goodID), valid},
	} {
		size := int64(len(fixture.payload))
		require.NoError(t, fs.Write(ctx, fileservice.IOVector{
			FilePath: fixture.file, Entries: []fileservice.IOEntry{{Size: size, Data: []byte(fixture.payload)}},
		}))
		group = append(group, &FileMeta{FilePath: fixture.file, FileSize: size})
	}
	merge, err := NewMerge(ctx, "", WithTable(tbl), WithFileService(fs))
	require.NoError(t, err)
	t.Cleanup(merge.Stop)
	expectMetricLoad(mock, tbl, goodID, valid, true)
	expectMetricCommit(mock)
	require.NoError(t, merge.doMergeFiles(ctx, group))
	for _, file := range group[:3] {
		_, err := fs.StatFile(ctx, file.FilePath)
		require.NoError(t, err)
	}
	_, err = fs.StatFile(ctx, group[3].FilePath)
	require.True(t, moerr.IsMoErrCode(err, moerr.ErrFileNotFound))

	// Once the original batch is verified undelivered, an operator can
	// publish the same bytes under a stable, versioned filename.
	recoveryID := uuid.New()
	recovered := table.MetricBatchPath(group[0].FilePath, recoveryID)
	require.NoError(t, fs.Write(ctx, fileservice.IOVector{
		FilePath: recovered, Entries: []fileservice.IOEntry{{Size: int64(len(valid)), Data: []byte(valid)}},
	}))
	expectMetricLoad(mock, tbl, recoveryID, valid, true)
	expectMetricCommit(mock)
	require.NoError(t, merge.doMergeFiles(ctx, []*FileMeta{{FilePath: recovered, FileSize: int64(len(valid))}}))
	_, err = fs.StatFile(ctx, recovered)
	require.True(t, moerr.IsMoErrCode(err, moerr.ErrFileNotFound))
	_, err = fs.StatFile(ctx, group[0].FilePath)
	require.NoError(t, err)
}

type metricWriteFailure struct {
	fileservice.FileService
	mu          sync.Mutex
	failurePath string
	failures    int
	commitFirst bool
}

var errMetricTestWrite = errors.New("injected metric upload error")

func (fs *metricWriteFailure) Write(ctx context.Context, vector fileservice.IOVector) error {
	if fs.failurePath != "" && vector.FilePath != fs.failurePath {
		return fs.FileService.Write(ctx, vector)
	}
	fs.mu.Lock()
	defer fs.mu.Unlock()
	if fs.failures == 0 {
		return fs.FileService.Write(ctx, vector)
	}
	if fs.commitFirst {
		if err := fs.FileService.Write(ctx, vector); err != nil {
			return err
		}
		fs.commitFirst = false
	}
	fs.failures--
	return errMetricTestWrite
}

func TestMetricPublicationRetryPreservesSequence(t *testing.T) {
	for _, committed := range []bool{false, true} {
		name := "missing"
		if committed {
			name = "unknown_put_committed"
		}
		t.Run(name, func(t *testing.T) {
			ctx := t.Context()
			base, err := fileservice.NewLocalETLFS("etl", t.TempDir())
			require.NoError(t, err)
			t.Cleanup(func() { base.Close(context.Background()) })
			fs := &metricWriteFailure{FileService: base, failurePath: "first.csv", failures: 2, commitFirst: committed}
			publisher := newMetricPublisher(false)
			first := &metricFileWriter{ctx: ctx, fs: fs, path: "first.csv", publisher: publisher}
			payload := []byte("first sample")
			_, err = first.WriteString(util.UnsafeBytesToString(payload))
			require.ErrorIs(t, err, errMetricTestWrite)
			clear(payload)
			_, err = base.StatFile(ctx, first.path)
			if committed {
				require.NoError(t, err)
			} else {
				require.True(t, moerr.IsMoErrCode(err, moerr.ErrFileNotFound))
			}

			// Cancellation releases a writer waiting for its stream without
			// consuming a sequence number or taking ownership of the pending file.
			canceled, cancel := context.WithCancel(ctx)
			cancel()
			waiting := &metricFileWriter{ctx: canceled, fs: fs, path: "canceled.csv", publisher: publisher}
			_, err = waiting.WriteString("canceled")
			require.ErrorIs(t, err, context.Canceled)

			handle := func(name string) error {
				file := &metricFileWriter{ctx: ctx, fs: fs, path: name + ".csv", publisher: publisher}
				csv := etl.NewCSVWriter(ctx, file)
				require.NoError(t, csv.WriteStrings([]string{name + " sample"}))
				_, err := table.NewRowRequest(csv, nil).Handle()
				return err
			}

			// The retry of the first batch fails again, but the second
			// request can still publish its own batch before it is released.
			require.NoError(t, handle("later"))
			require.EqualValues(t, 2, publisher.next)
			require.NoError(t, handle("last"))
			factory := &metricWriterFactory{fs: fs}
			factory.publishers.Store([2]string{"sys", "metric"}, publisher)
			require.NoError(t, factory.DrainMetricUploads(ctx, "sys", "metric"))
			for seq, file := range []string{first.path, "later.csv", "last.csv"} {
				vec := fileservice.IOVector{FilePath: file, Entries: []fileservice.IOEntry{{Size: -1}}}
				require.NoError(t, base.Read(ctx, &vec))
				wire := vec.Entries[0].Data
				require.Equal(t, uint64(seq+1), binary.BigEndian.Uint64(wire[16:24]))
				want := strings.TrimSuffix(file, ".csv") + " sample"
				if seq != 0 {
					want += "\n"
				}
				require.Equal(t, want, string(wire[24:]))
				vec.Release()
			}
		})
	}
}

type slowMetricRetryFS struct {
	fileservice.FileService
	attempts atomic.Int32
	written  chan string
}

func (fs *slowMetricRetryFS) Write(ctx context.Context, vec fileservice.IOVector) error {
	if fs.attempts.Add(1) == 1 {
		return errMetricTestWrite
	}
	timer := time.NewTimer(1500 * time.Millisecond)
	defer timer.Stop()
	select {
	case <-timer.C:
	case <-ctx.Done():
		return ctx.Err()
	}
	if err := fs.FileService.Write(ctx, vec); err != nil {
		return err
	}
	fs.written <- vec.FilePath
	return nil
}

func TestMetricPublicationRetriesSlowWrite(t *testing.T) {
	for _, shutdown := range []bool{false, true} {
		t.Run(fmt.Sprintf("shutdown=%t", shutdown), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				ctx, cancel := context.WithCancel(t.Context())
				defer cancel()
				base, err := fileservice.NewMemoryFS("etl", fileservice.DisabledCacheConfig, nil)
				require.NoError(t, err)
				fs := &slowMetricRetryFS{FileService: base, written: make(chan string, 1)}
				publisher := newMetricPublisher(false)
				first := &metricFileWriter{ctx: ctx, fs: fs, path: "slow.csv", publisher: publisher}
				if !shutdown {
					first.collectorCtx = ctx
				}
				const payload = "original metric sample\n"
				_, err = first.WriteString(payload)
				if shutdown {
					require.ErrorIs(t, err, errMetricTestWrite)
					drainCtx, cancelDrain := context.WithTimeout(ctx, 5*time.Second)
					defer cancelDrain()
					factory := &metricWriterFactory{fs: fs}
					factory.publishers.Store([2]string{"sys", "metric"}, publisher)
					submitted := make(chan struct{})
					close(submitted)
					require.NoError(t, factory.DrainMetricCollector(drainCtx, "sys", "metric", submitted))
				} else {
					require.NoError(t, err)
				}
				select {
				case path := <-fs.written:
					require.Equal(t, first.path, path)
				case <-time.After(5 * time.Second):
					t.Fatal("the recovered storage never completed a retry")
				}
				vec := fileservice.IOVector{FilePath: first.path, Entries: []fileservice.IOEntry{{Size: -1}}}
				require.NoError(t, base.Read(ctx, &vec))
				defer vec.Release()
				wire := vec.Entries[0].Data
				require.Len(t, wire, metricFileHeaderSize+len(payload))
				require.Equal(t, publisher.id[:], wire[:16])
				require.EqualValues(t, 1, binary.BigEndian.Uint64(wire[16:metricFileHeaderSize]))
				require.Equal(t, payload, string(wire[metricFileHeaderSize:]))
				require.EqualValues(t, 2, fs.attempts.Load())
			})
		})
	}
}

type stalledMetricFileService struct {
	fileservice.FileService
	started  chan struct{}
	release  chan struct{}
	finished chan struct{}
	attempts atomic.Int32
}

func (fs *stalledMetricFileService) Write(ctx context.Context, vec fileservice.IOVector) error {
	if vec.FilePath != "first.csv" {
		if strings.HasPrefix(vec.FilePath, "queued-") {
			select {
			case <-fs.release:
			default:
				return errMetricTestWrite
			}
		}
		return fs.FileService.Write(ctx, vec)
	}
	switch fs.attempts.Add(1) {
	case 1:
		return errMetricTestWrite
	case 2:
		defer close(fs.finished)
		close(fs.started)
		// Model a backend that holds the request and its buffers after
		// cancellation, then commits when storage becomes responsive.
		<-fs.release
		return fs.FileService.Write(context.WithoutCancel(ctx), vec)
	default:
		return errors.New("unexpected second attempt while retry is in flight")
	}
}

func TestMetricPublicationStalledRetryAllowsLaterKey(t *testing.T) {
	synctest.Test(t, checkStalledMetricRetry)
}

func checkStalledMetricRetry(t *testing.T) {
	base, err := fileservice.NewMemoryFS("etl", fileservice.DisabledCacheConfig, nil)
	require.NoError(t, err)
	t.Cleanup(func() { base.Close(context.Background()) })
	fs := &stalledMetricFileService{
		FileService: base,
		started:     make(chan struct{}),
		release:     make(chan struct{}),
		finished:    make(chan struct{}),
	}
	release := sync.OnceFunc(func() { close(fs.release) })
	t.Cleanup(func() {
		release()
		select {
		case <-fs.started:
			<-fs.finished
		default:
		}
	})
	publisher := newMetricPublisher(false)
	factory := &metricWriterFactory{fs: fs}
	factory.publishers.Store([2]string{"sys", "metric"}, publisher)
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	first := &metricFileWriter{ctx: ctx, fs: fs, path: "first.csv", publisher: publisher}
	later := &metricFileWriter{ctx: ctx, fs: fs, path: "later.csv", publisher: publisher}

	_, err = first.WriteString("first sample")
	require.ErrorIs(t, err, errMetricTestWrite)
	laterDone := make(chan error, 1)
	go func() {
		_, err := later.WriteString("later sample")
		laterDone <- err
		close(laterDone)
	}()
	defer func() {
		release()
		<-laterDone
	}()
	select {
	case <-fs.started:
	case <-ctx.Done():
		t.Fatal("pending retry did not reach storage")
	}
	select {
	case err := <-laterDone:
		require.NoError(t, err)
	case <-time.After(3 * time.Second):
		t.Fatal("later key could not publish while the old retry was in flight")
	}
	_, err = base.StatFile(ctx, first.path)
	require.True(t, moerr.IsMoErrCode(err, moerr.ErrFileNotFound))
	for i := range maxMetricPendingFiles - 1 {
		queued := &metricFileWriter{ctx: ctx, fs: fs, path: fmt.Sprintf("queued-%d.csv", i), publisher: publisher}
		_, err = queued.WriteString("queued sample")
		require.ErrorIs(t, err, errMetricTestWrite)
	}
	atCapacity := &metricFileWriter{ctx: ctx, fs: fs, path: "at-capacity.csv", publisher: publisher}
	_, err = atCapacity.WriteString("at-capacity sample")
	require.NoError(t, err)

	retryCtx, cancelRetry := context.WithTimeout(ctx, 100*time.Millisecond)
	defer cancelRetry()
	sameKey := *first
	sameKey.ctx = retryCtx
	_, err = sameKey.WriteString("first sample")
	require.ErrorIs(t, err, context.DeadlineExceeded)

	drainCtx, cancelDrain := context.WithTimeout(ctx, 100*time.Millisecond)
	defer cancelDrain()
	require.ErrorIs(t, factory.DrainMetricUploads(drainCtx, "sys", "metric"), context.DeadlineExceeded)
	require.EqualValues(t, 2, fs.attempts.Load(), "cancellation must not release ownership of the stalled write")

	release()
	require.NoError(t, factory.DrainMetricUploads(ctx, "sys", "metric"))
	require.EqualValues(t, maxMetricPendingFiles+2, publisher.next)
	for file, sequence := range map[string]int{
		first.path: 1, later.path: 2, atCapacity.path: maxMetricPendingFiles + 2,
	} {
		vec := fileservice.IOVector{FilePath: file, Entries: []fileservice.IOEntry{{Size: -1}}}
		require.NoError(t, base.Read(ctx, &vec))
		defer vec.Release()
		wire := vec.Entries[0].Data
		require.EqualValues(t, sequence, binary.BigEndian.Uint64(wire[16:24]))
		require.Equal(t, strings.TrimSuffix(file, ".csv")+" sample", string(wire[metricFileHeaderSize:]))
	}
}

type blockedInitialMetricUploads struct {
	fileservice.FileService
	started chan string
	release chan struct{}
}

func (fs *blockedInitialMetricUploads) Write(ctx context.Context, vec fileservice.IOVector) error {
	if strings.HasPrefix(vec.FilePath, "blocked-") {
		fs.started <- vec.FilePath
		<-fs.release
	}
	return fs.FileService.Write(context.WithoutCancel(ctx), vec)
}

func TestMetricPublicationStalledInitialUploadKeepsItsKeyAndCapacity(t *testing.T) {
	base, err := fileservice.NewLocalETLFS("etl", t.TempDir())
	require.NoError(t, err)
	defer base.Close(context.Background())
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	fs := &blockedInitialMetricUploads{
		FileService: base, started: make(chan string, maxMetricNewUploads+1), release: make(chan struct{}),
	}
	publisher := newMetricPublisher(false)
	factory := &metricWriterFactory{fs: fs}
	factory.publishers.Store([2]string{"sys", "metric"}, publisher)
	release := sync.OnceFunc(func() { close(fs.release) })
	defer func() {
		release()
		drainCtx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		_ = factory.DrainMetricUploads(drainCtx, "sys", "metric")
	}()
	startBlocked := func(index int) {
		key := fmt.Sprintf("blocked-%d.csv", index)
		writeCtx, cancel := context.WithCancel(ctx)
		defer cancel()
		done := make(chan error, 1)
		payload := []byte("original bytes")
		go func() {
			writer := metricFileWriter{ctx: writeCtx, fs: fs, path: key, publisher: publisher}
			_, err := writer.WriteString(util.UnsafeBytesToString(payload))
			done <- err
		}()
		select {
		case got := <-fs.started:
			require.Equal(t, key, got)
		case <-ctx.Done():
			t.Fatal("initial upload did not reach storage")
		}
		cancel()
		select {
		case err := <-done:
			require.ErrorIs(t, err, context.Canceled)
		case <-ctx.Done():
			t.Fatal("caller stayed blocked after canceling the initial upload")
		}
		clear(payload)
	}

	startBlocked(0)
	later := metricFileWriter{ctx: ctx, fs: fs, path: "later.csv", publisher: publisher}
	_, err = later.WriteString("later sample")
	require.NoError(t, err)
	_, err = base.StatFile(ctx, later.path)
	require.NoError(t, err)

	for i := 1; i < maxMetricNewUploads; i++ {
		startBlocked(i)
	}
	shortCtx, cancelShort := context.WithTimeout(ctx, 100*time.Millisecond)
	defer cancelShort()
	duplicate := metricFileWriter{ctx: shortCtx, fs: fs, path: "blocked-0.csv", publisher: publisher}
	_, err = duplicate.WriteString("different payload")
	require.ErrorIs(t, err, context.DeadlineExceeded)
	require.Empty(t, fs.started)

	shortCtx, cancelAdmission := context.WithTimeout(ctx, 100*time.Millisecond)
	defer cancelAdmission()
	full := metricFileWriter{ctx: shortCtx, fs: fs, path: "blocked-overflow.csv", publisher: publisher}
	_, err = full.WriteString("must stay unadmitted")
	require.ErrorIs(t, err, context.DeadlineExceeded)
	require.Empty(t, fs.started)

	drainCtx, cancelDrain := context.WithTimeout(ctx, 100*time.Millisecond)
	defer cancelDrain()
	require.ErrorIs(t, factory.DrainMetricUploads(drainCtx, "sys", "metric"), context.DeadlineExceeded)

	release()
	require.NoError(t, factory.DrainMetricUploads(ctx, "sys", "metric"))
	for i := range maxMetricNewUploads {
		vec := fileservice.IOVector{FilePath: fmt.Sprintf("blocked-%d.csv", i), Entries: []fileservice.IOEntry{{Size: -1}}}
		require.NoError(t, base.Read(ctx, &vec))
		wire := vec.Entries[0].Data
		seq := i + 2
		if i == 0 {
			seq = 1
		}
		require.EqualValues(t, seq, binary.BigEndian.Uint64(wire[16:24]))
		require.Equal(t, "original bytes", string(wire[metricFileHeaderSize:]))
		vec.Release()
	}
	require.EqualValues(t, maxMetricNewUploads+1, publisher.next)
}

type saturatedMetricFileService struct {
	fileservice.FileService
	pendingBlocked bool
	activeFailures int
	activeAttempts atomic.Int32
	activeSequence atomic.Uint64
	cancelActive   context.CancelFunc
}

func (fs *saturatedMetricFileService) Write(ctx context.Context, vec fileservice.IOVector) error {
	if vec.FilePath != "active.csv" {
		if fs.pendingBlocked {
			return errMetricTestWrite
		}
		return fs.FileService.Write(ctx, vec)
	}
	attempt := fs.activeAttempts.Add(1)
	sequence := binary.BigEndian.Uint64(vec.Entries[0].Data[16:24])
	if attempt == 1 {
		fs.activeSequence.Store(sequence)
	} else if sequence != fs.activeSequence.Load() {
		return errors.New("active metric upload changed sequence")
	}
	if fs.cancelActive != nil {
		fs.cancelActive()
		return errMetricTestWrite
	}
	if fs.activeFailures > 0 {
		fs.activeFailures--
		return errMetricTestWrite
	}
	return fs.FileService.Write(ctx, vec)
}

func TestMetricPublicationRetryBufferFull(t *testing.T) {
	for _, capacity := range []struct {
		name    string
		files   int
		payload string
	}{
		{"file_count", maxMetricPendingFiles, "pending sample"},
		{"payload_bytes", 1, strings.Repeat("p", maxMetricPendingBytes)},
	} {
		for _, scenario := range []string{"healthy_key", "recovered_key", "canceled"} {
			t.Run(capacity.name+"/"+scenario, func(t *testing.T) {
				t.Parallel()
				ctx, cancel := context.WithCancel(t.Context())
				defer cancel()
				base, err := fileservice.NewLocalETLFS("etl", t.TempDir())
				require.NoError(t, err)
				t.Cleanup(func() { base.Close(context.Background()) })
				fs := &saturatedMetricFileService{FileService: base, pendingBlocked: true}
				publisher := newMetricPublisher(false)
				fileWriter := func(file string) *metricFileWriter {
					return &metricFileWriter{ctx: ctx, fs: fs, path: file, publisher: publisher}
				}
				for i := range capacity.files {
					_, err := fileWriter(strconv.Itoa(i) + ".csv").WriteString(capacity.payload)
					require.ErrorIs(t, err, errMetricTestWrite)
				}

				switch scenario {
				case "recovered_key":
					fs.activeFailures = 1
				case "canceled":
					fs.cancelActive = cancel
				}
				csv := etl.NewCSVWriter(ctx, fileWriter("active.csv"))
				require.NoError(t, csv.WriteStrings([]string{"new sample"}))
				_, err = table.NewRowRequest(csv, nil).Handle()
				if scenario == "canceled" {
					require.ErrorIs(t, err, context.Canceled)
					_, err = base.StatFile(t.Context(), "active.csv")
					require.True(t, moerr.IsMoErrCode(err, moerr.ErrFileNotFound))
				} else {
					require.NoError(t, err)
					vec := fileservice.IOVector{FilePath: "active.csv", Entries: []fileservice.IOEntry{{Size: -1}}}
					require.NoError(t, base.Read(ctx, &vec))
					defer vec.Release()
					require.Equal(t, "new sample\n", string(vec.Entries[0].Data[metricFileHeaderSize:]))
				}
				wantAttempts := 1
				if scenario == "recovered_key" {
					wantAttempts = 2
				}
				require.EqualValues(t, wantAttempts, fs.activeAttempts.Load())
				require.EqualValues(t, capacity.files+1, fs.activeSequence.Load())
				publisher.mu.Lock()
				next := publisher.next
				pendingCount, pendingBytes := len(publisher.pending), publisher.pendingBytes
				publisher.mu.Unlock()
				require.EqualValues(t, capacity.files+1, next)
				require.Equal(t, capacity.files, pendingCount)
				require.Equal(t, capacity.files*len(capacity.payload), pendingBytes)
			})
		}
	}
}

func TestMetricLegacyApprovalReplaysInPlace(t *testing.T) {
	for _, fixture := range []struct {
		tbl     *table.Table
		payload string
	}{
		{mometric.SingleMetricTable, "m," + sampleTime + ",1,cn,CN,sys,0,select\n"},
		{mometric.SqlStatementCUTable, "sys," + sampleTime + ",1,cn,CN,internal_sql\n"},
	} {
		t.Run(fixture.tbl.GetName(), func(t *testing.T) {
			ctx := t.Context()
			fs, err := fileservice.NewLocalETLFS("etl", t.TempDir())
			require.NoError(t, err)
			t.Cleanup(func() { fs.Close(context.Background()) })
			mock := metricDeliveryDB(t)
			now := time.Date(2026, 11, 25, 8, 9, 10, 0, time.UTC)
			dir := fixture.tbl.PathBuilder.Build("sys", table.MergeLogTypeLogs, now, fixture.tbl.Database, fixture.tbl.Table)
			approved := path.Join(dir, "1795599361_cn_CN_111111111.csv")
			ambiguous := path.Join(dir, "1795599361_cn_CN_111111112.csv")
			changed := path.Join(dir, "1795599361_cn_CN_111111113.csv")
			put := func(file, payload string) {
				t.Helper()
				require.NoError(t, fs.Write(ctx, fileservice.IOVector{
					FilePath: file, Entries: []fileservice.IOEntry{{Size: int64(len(payload)), Data: []byte(payload)}},
				}))
			}
			for _, file := range []string{approved, ambiguous, changed} {
				put(file, fixture.payload)
			}
			digest := sha256.Sum256([]byte(fixture.payload))
			put(legacyMetricApprovalPath(approved), hex.EncodeToString(digest[:])+"\n")
			other := sha256.Sum256([]byte("older object"))
			put(legacyMetricApprovalPath(changed), hex.EncodeToString(other[:]))

			id := uuid.NewSHA1(uuid.NameSpaceOID, append([]byte("matrixone/legacy-metrics/"+approved+"\x00"), digest[:]...))
			expectMetricLoad(mock, fixture.tbl, id, fixture.payload, true)
			expectMetricCommit(mock)
			merge, err := NewMerge(ctx, "", WithFileService(fs), WithTable(fixture.tbl))
			require.NoError(t, err)
			t.Cleanup(merge.Stop)
			require.NoError(t, merge.Main(ctx))
			_, err = fs.StatFile(ctx, approved)
			require.True(t, moerr.IsMoErrCode(err, moerr.ErrFileNotFound))
			for _, protected := range []string{ambiguous, changed} {
				_, err = fs.StatFile(ctx, protected)
				require.NoError(t, err)
			}
			// Restore the same object. Its replay identity does not change.
			put(approved, fixture.payload)
			expectCommittedReceipt(mock, id)
			require.NoError(t, merge.Main(ctx))
			_, err = fs.StatFile(ctx, approved)
			require.True(t, moerr.IsMoErrCode(err, moerr.ErrFileNotFound))
		})
	}
}

func TestMetricConfirmedCleanupRecovers(t *testing.T) {
	for _, markerStored := range []bool{true, false} {
		name := "marker"
		if !markerStored {
			name = "unavailable_storage"
		}
		t.Run(name, func(t *testing.T) {
			ctx := t.Context()
			base, err := fileservice.NewLocalETLFS("etl", t.TempDir())
			require.NoError(t, err)
			t.Cleanup(func() { base.Close(context.Background()) })
			fs := &metricWriteFailure{FileService: base}
			if !markerStored {
				fs.failures = 1
			}
			mock := metricDeliveryDB(t)
			tbl := mometric.SingleMetricTable
			payload := "m," + sampleTime + ",1,cn,CN,sys,0,select\n"
			now := time.Now()
			factory := GetWriterFactory(fs, "cn", "CN", true)
			flush := func() {
				t.Helper()
				writer := factory.GetRowWriter(ctx, "sys", tbl, now)
				writer.(table.BufferSettable).SetBuffer(bytes.NewBufferString(payload), nil)
				_, err := writer.FlushAndClose()
				require.NoError(t, err)
			}
			deleteReceipt := "delete from system_metrics.metric_batch_receipt where batch_id = ?"
			expectOrigin := func(id *metricReceiptArgument) {
				mock.ExpectExec("^START TRANSACTION$").WillReturnResult(sqlmock.NewResult(0, 0))
				mock.ExpectExec(regexp.QuoteMeta(insertReceipt)).WithArgs(id, id).WillReturnResult(sqlmock.NewResult(0, 1))
				expectMetricLoadSQL(mock, tbl, payload)
				mock.ExpectExec(regexp.QuoteMeta(metricFileFenceSQL)).WithArgs(sqlmock.AnyArg(), -1).WillReturnResult(sqlmock.NewResult(0, 1))
				expectMetricCommit(mock)
			}
			first := &metricReceiptArgument{}
			expectOrigin(first)
			mock.ExpectExec(regexp.QuoteMeta(deleteReceipt)).WithArgs(first).
				WillReturnError(commitUnknown)
			flush()
			marker := table.SequencedMetricBatchLogPath("sys", tbl, now, first.id)
			if markerStored {
				// A separate merger can retry the cleanup without loading rows.
				info, err := base.StatFile(ctx, marker)
				require.NoError(t, err)
				require.EqualValues(t, metricFileHeaderSize, info.Size)
				merge, err := NewMerge(ctx, "", WithTable(tbl), WithFileService(base))
				require.NoError(t, err)
				t.Cleanup(merge.Stop)
				mock.ExpectExec(regexp.QuoteMeta(deleteReceipt)).WithArgs(first.id.String()).WillReturnError(commitUnknown)
				require.ErrorIs(t, merge.mergeMetricFile(ctx, marker), commitUnknown)
				_, err = base.StatFile(ctx, marker)
				require.NoError(t, err)
				mock.ExpectExec(regexp.QuoteMeta(deleteReceipt)).WithArgs(first.id.String()).WillReturnResult(sqlmock.NewResult(0, 0))
				require.NoError(t, merge.Main(ctx))
				_, err = base.StatFile(ctx, marker)
				require.True(t, moerr.IsMoErrCode(err, moerr.ErrFileNotFound))
				return
			}
			// If the cleanup marker cannot be published, another failed
			// cleanup sends a new batch directly to the file path.
			mock.ExpectExec(regexp.QuoteMeta(deleteReceipt)).WithArgs(first.id.String()).WillReturnError(commitUnknown)
			flush()
			mock.ExpectExec(regexp.QuoteMeta(deleteReceipt)).WithArgs(first.id.String()).WillReturnResult(sqlmock.NewResult(0, 1))
			second := &metricReceiptArgument{}
			expectOrigin(second)
			mock.ExpectExec(regexp.QuoteMeta(deleteReceipt)).WithArgs(second).WillReturnResult(sqlmock.NewResult(0, 1))
			flush()
			require.NotEqual(t, first.id, second.id)
		})
	}
}
