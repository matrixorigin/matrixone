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
	"database/sql"
	"encoding/csv"
	"errors"
	"fmt"
	"github.com/DATA-DOG/go-sqlmock"
	"path"
	"reflect"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/common/runtime"
	"github.com/matrixorigin/matrixone/pkg/config"
	"github.com/matrixorigin/matrixone/pkg/fileservice"
	"github.com/matrixorigin/matrixone/pkg/logutil"
	"github.com/matrixorigin/matrixone/pkg/pb/metadata"
	"github.com/matrixorigin/matrixone/pkg/pb/task"
	"github.com/matrixorigin/matrixone/pkg/taskservice"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/matrixorigin/matrixone/pkg/util/export/etl"
	db_holder "github.com/matrixorigin/matrixone/pkg/util/export/etl/db"
	"github.com/matrixorigin/matrixone/pkg/util/export/table"
	"github.com/matrixorigin/matrixone/pkg/util/json"
	"github.com/matrixorigin/matrixone/pkg/util/trace"

	"github.com/lni/goutils/leaktest"
	"github.com/robfig/cron/v3"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func init() {
	// Tips: Op 'time.Local = time.FixedZone(...)' would cause DATA RACE against to time.Now()

	table.RegisterTableDefine(dummyTable)
	runtime.SetupServiceBasedRuntime("", runtime.NewRuntime(metadata.ServiceType_CN, "test", logutil.GetGlobalLogger()))
}

var mux sync.Mutex

var dummyStrColumn = table.Column{Name: "str", ColType: table.TVarchar, Scale: 32, Default: "", Comment: "str column"}
var dummyInt64Column = table.Column{Name: "int64", ColType: table.TInt64, Default: "0", Comment: "int64 column"}
var dummyFloat64Column = table.Column{Name: "float64", ColType: table.TFloat64, Default: "0.0", Comment: "float64 column"}

var dummyTable = &table.Table{
	Account:          "test",
	Database:         "db_dummy",
	Table:            "tbl_dummy",
	Columns:          []table.Column{dummyStrColumn, dummyInt64Column, dummyFloat64Column},
	PrimaryKeyColumn: []table.Column{dummyStrColumn, dummyInt64Column},
	Engine:           table.ExternalTableEngine,
	Comment:          "dummy table",
	PathBuilder:      table.NewAccountDatePathBuilder(),
	TableOptions:     nil,
}

func dummyFillTable(str string, i int64, f float64) *table.Row {
	row := dummyTable.GetRow(context.TODO())
	row.SetColumnVal(dummyStrColumn, table.StringField(str))
	row.SetColumnVal(dummyInt64Column, table.Int64Field(i))
	row.SetColumnVal(dummyFloat64Column, table.Float64Field(f))
	return row
}

func TestInitCronExpr(t *testing.T) {
	type args struct {
		duration time.Duration
	}
	tests := []struct {
		name           string
		args           args
		wantErr        bool
		wantExpr       string
		expectDuration time.Duration
	}{
		{name: "1h", args: args{duration: 1 * time.Hour}, wantErr: false, wantExpr: MergeTaskCronExprEvery1Hour},
		{name: "2h", args: args{duration: 2 * time.Hour}, wantErr: false, wantExpr: MergeTaskCronExprEvery2Hour},
		{name: "4h", args: args{duration: 4 * time.Hour}, wantErr: false, wantExpr: MergeTaskCronExprEvery4Hour},
		{name: "3h", args: args{duration: 3 * time.Hour}, wantErr: false, wantExpr: "0 0 3,6,9,12,15,18,21 * * *"},
		{name: "5h", args: args{duration: 5 * time.Hour}, wantErr: false, wantExpr: "0 0 5,10,15,20 * * *"},
		{name: "5min", args: args{duration: 5 * time.Minute}, wantErr: false, wantExpr: MergeTaskCronExprEvery05Min},
		{name: "15min", args: args{duration: 15 * time.Minute}, wantErr: false, wantExpr: MergeTaskCronExprEvery15Min},
		{name: "7min", args: args{duration: 7 * time.Minute}, wantErr: false, wantExpr: "@every 10m", expectDuration: 10 * time.Minute},
		{name: "15s", args: args{duration: 15 * time.Second}, wantErr: false, wantExpr: "@every 15s", expectDuration: 15 * time.Second},
		{name: "2min", args: args{duration: 2 * time.Minute}, wantErr: false, wantExpr: "@every 120s", expectDuration: 2 * time.Minute},
		{name: "13h", args: args{duration: 13 * time.Hour}, wantErr: true, wantExpr: ""},
	}

	ctx := context.Background()
	parser := cron.NewParser(
		cron.Second |
			cron.Minute |
			cron.Hour |
			cron.Dom |
			cron.Month |
			cron.Dow |
			cron.Descriptor)
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := InitCronExpr(ctx, tt.args.duration)
			if tt.wantErr {
				var e *moerr.Error
				require.True(t, errors.As(err, &e))
				require.True(t, moerr.IsMoErrCode(e, moerr.ErrNotSupported))
			} else {
				require.Equal(t, tt.wantExpr, MergeTaskCronExpr)

				sche, err := parser.Parse(MergeTaskCronExpr)
				require.Nil(t, err)

				now := time.Unix(60, 0).UTC()
				next := sche.Next(time.UnixMilli(now.UnixMilli()).UTC())
				t.Logf("duration: %v, expr: %s, next: %v", tt.args.duration, MergeTaskCronExpr, next)
				if tt.expectDuration > 0 {
					require.Equal(t, tt.expectDuration, next.Sub(now))
				} else {
					require.Equal(t, tt.args.duration-time.Minute, next.Sub(now))
				}
			}
		})
	}
}

func newETLWriter(ctx context.Context, fs fileservice.FileService, filePath string, buf []byte, tbl *table.Table, mp *mpool.MPool) (ETLWriter, error) {

	if strings.LastIndex(filePath, table.TaeExtension) > 0 {
		writer := etl.NewTAEWriter(ctx, tbl, mp, filePath, fs)
		return writer, nil
	} else {
		// CSV
		fsWriter := etl.NewFSWriter(ctx, fs, etl.WithFilePath(filePath))
		return etl.NewCSVWriter(ctx, fsWriter), nil
	}
}

func getdummyMpool() *mpool.MPool {
	mp, err := mpool.NewMPool("testETL", 0, mpool.NoFixed)
	if err != nil {
		panic(err)
	}
	return mp
}

func TestDiscardIncompatibleFile(t *testing.T) {
	ctx := context.Background()
	fs := testutil.NewFS(t)
	t.Cleanup(func() { fs.Close(context.Background()) })
	filePath := "etl:sys/logs/legacy-statement-info.csv"
	require.NoError(t, fs.Write(ctx, fileservice.IOVector{
		FilePath: filePath,
		Entries:  []fileservice.IOEntry{{Size: int64(len("legacy")), Data: []byte("legacy")}},
	}))

	merge, err := NewMerge(ctx, "", WithFileService(fs), WithTable(dummyTable))
	require.NoError(t, err)
	require.NoError(t, merge.discardIncompatibleFile(ctx, &FileMeta{FilePath: filePath}, db_holder.ErrIncompatibleStatementInfoRecord))

	_, err = fs.StatFile(ctx, filePath)
	require.Error(t, err)

	canceledCtx, cancel := context.WithCancel(ctx)
	cancel()
	require.Error(t, merge.discardIncompatibleFile(canceledCtx, &FileMeta{FilePath: filePath}, db_holder.ErrIncompatibleStatementInfoRecord))
}

func TestMergeDiscardsIncompatibleStatementInfoFile(t *testing.T) {
	ctx := context.Background()
	fs := testutil.NewFS(t)
	t.Cleanup(func() { fs.Close(context.Background()) })
	filePath := "etl:sys/logs/legacy-statement-info.csv"
	require.NoError(t, fs.Write(ctx, fileservice.IOVector{
		FilePath: filePath,
		Entries:  []fileservice.IOEntry{{Size: int64(len("statement\n")), Data: []byte("statement\n")}},
	}))

	statementInfoTable := &table.Table{Table: "statement_info"}
	merge, err := NewMerge(ctx, "", WithFileService(fs), WithTable(statementInfoTable))
	require.NoError(t, err)
	merge.isRecordExisted = func(context.Context, []string, *table.Table, db_holder.DBConnProvider) (bool, error) {
		return false, db_holder.ErrIncompatibleStatementInfoRecord
	}

	require.NoError(t, merge.doMergeFiles(ctx, []*FileMeta{{FilePath: filePath}}))
	_, err = fs.StatFile(ctx, filePath)
	require.Error(t, err)
}

func TestETLMergeCanceledBeforeWork(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	merge, err := NewMerge(ctx, "", WithFileService(testutil.NewFS(t)), WithTable(dummyTable))
	require.NoError(t, err)
	defer merge.Stop()
	require.ErrorIs(t, merge.doMergeFiles(ctx, nil), context.Canceled)
	require.Empty(t, merge.runningJobs)
	require.ErrorIs(t, merge.Main(ctx), context.Canceled)
	require.ErrorIs(t, LongRunETLMerge(ctx, "", task.AsyncTask{}, merge.logger,
		WithFileService(merge.fs)), context.Canceled)
}

type mergeWaitContext struct {
	context.Context
	waiting chan struct{}
	once    sync.Once
}

func (c *mergeWaitContext) Done() <-chan struct{} {
	c.once.Do(func() { close(c.waiting) })
	return c.Context.Done()
}

func TestETLMergeCancellationWhileWaiting(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	merge, err := NewMerge(ctx, "", WithFileService(testutil.NewFS(t)), WithTable(dummyTable), WithMaxMergeJobs(1))
	require.NoError(t, err)
	defer merge.Stop()
	merge.runningJobs <- struct{}{}
	defer func() { <-merge.runningJobs }()
	done := make(chan error, 1)
	waitCtx := &mergeWaitContext{Context: ctx, waiting: make(chan struct{})}
	go func() { done <- merge.doMergeFiles(waitCtx, nil) }()
	select {
	case <-waitCtx.waiting:
	case <-time.After(time.Second):
		cancel()
		<-merge.runningJobs
		<-done
		merge.runningJobs <- struct{}{}
		t.Fatal("permit admission did not observe cancellation")
	}
	cancel()
	select {
	case err := <-done:
		require.ErrorIs(t, err, context.Canceled)
	case <-time.After(time.Second):
		// Unblock a regressed implementation before failing the test.
		<-merge.runningJobs
		<-done
		merge.runningJobs <- struct{}{}
		t.Fatal("canceled merge waited for another job's permit")
	}
	require.Len(t, merge.runningJobs, 1, "must not consume another job's permit")
}

func TestETLMergeCancellationPreservesFiles(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	fs := testutil.NewFS(t)
	files := []*FileMeta{{FilePath: "etl:sys/logs/cancel-first.csv"}, {FilePath: "etl:sys/logs/cancel-next.csv"}}
	for _, file := range files {
		require.NoError(t, fs.Write(ctx, fileservice.IOVector{
			FilePath: file.FilePath,
			Entries:  []fileservice.IOEntry{{Size: 10, Data: []byte("statement\n")}},
		}))
	}
	merge, err := NewMerge(ctx, "", WithFileService(fs), WithTable(&table.Table{Table: "statement_info"}))
	require.NoError(t, err)
	defer merge.Stop()
	merge.isRecordExisted = func(context.Context, []string, *table.Table, db_holder.DBConnProvider) (bool, error) {
		cancel()
		return false, context.Canceled
	}
	done := make(chan error, 1)
	go func() { done <- merge.doMergeFiles(ctx, files) }()
	select {
	case err := <-done:
		require.ErrorIs(t, err, context.Canceled)
	case <-time.After(time.Second):
		// Join even a regressed, non-cancelable retry before releasing its FS.
		<-done
		t.Fatal("canceled merge remained in upload backoff")
	}
	require.Empty(t, merge.runningJobs)
	for _, file := range files {
		_, err := fs.StatFile(context.Background(), file.FilePath)
		require.NoError(t, err, "unprocessed file must survive cancellation")
	}
}

func initSingleLogsFile(ctx context.Context, fs fileservice.FileService, tbl *table.Table, ts time.Time, ext string) (string, error) {
	mux.Lock()
	defer mux.Unlock()

	var newFilePath = func(ts time.Time) string {
		filename := tbl.PathBuilder.NewLogFilename(tbl.GetName(), "uuid", "node", ts, ext)
		p := tbl.PathBuilder.Build(tbl.Account, table.MergeLogTypeLogs, ts, tbl.Database, tbl.GetName())
		filepath := path.Join(p, filename)
		return filepath
	}

	buf := make([]byte, 0, 4096)

	ts1 := ts
	path := newFilePath(ts1)
	writer, _ := newETLWriter(ctx, fs, path, buf, tbl, getdummyMpool())
	writer.WriteStrings(dummyFillTable("row1", 1, 1.0).ToStrings())
	writer.WriteStrings(dummyFillTable("row2", 2, 2.0).ToStrings())
	writer.FlushAndClose()

	return path, nil
}

func TestMergeTaskExecutorFactory(t *testing.T) {
	defer leaktest.AfterTest(t)()
	for _, tc := range []struct {
		name     string
		exists   bool
		checkErr error
	}{
		{name: "already uploaded", exists: true},
		{name: "lookup failure retains file", checkErr: errors.New("controlled lookup failure")},
		{name: "upload failure retains file"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				ctx, cancel := context.WithCancel(trace.Generate(context.Background()))
				defer cancel()
				fs := testutil.NewSharedFS()
				defer fs.Close(context.Background())
				ts, err := time.Parse(time.DateOnly, "2021-01-01")
				require.NoError(t, err)
				filePath, err := initSingleLogsFile(ctx, fs, dummyTable, ts, table.CsvExtension)
				require.NoError(t, err)
				readSource := func() string {
					vector := fileservice.IOVector{FilePath: filePath, Entries: []fileservice.IOEntry{{Size: -1}}}
					defer vector.Release()
					require.NoError(t, fs.Read(ctx, &vector))
					return string(vector.Entries[0].Data)
				}
				original := readSource()
				if !tc.exists && tc.checkErr == nil {
					// Retain the original unconfigured-writer upload path. Stop
					// before executing if this package ever configures a real DB.
					_, err := db_holder.GetSQLWriterDBUser()
					require.Error(t, err)
				}
				checked := 0
				execute := MergeTaskExecutorFactory("", WithFileService(fs), func(m *Merge) {
					m.isRecordExisted = func(_ context.Context, row []string, tbl *table.Table, _ db_holder.DBConnProvider) (bool, error) {
						checked++
						require.Equal(t, dummyTable, tbl)
						require.Equal(t, "row1", row[0])
						return tc.exists, tc.checkErr
					}
				})
				require.ErrorContains(t, execute(ctx, &task.CronTask{}), "invalid task type")
				require.NoError(t, execute(ctx, &task.AsyncTask{Metadata: task.TaskMetadata{
					Context: []byte(strings.Join([]string{dummyTable.GetIdentify(), "2021-01-01"}, ParamSeparator)),
				}}))
				require.Equal(t, 1, checked, "factory must process the fixture, not return vacuously")

				var files []string
				dirs := []string{"/"}
				for len(dirs) > 0 {
					entries, err := fileservice.SortedList(fs.List(ctx, dirs[0]))
					require.NoError(t, err)
					for _, entry := range entries {
						p := path.Join(dirs[0], entry.Name)
						if entry.IsDir {
							dirs = append(dirs, p)
						} else {
							files = append(files, p)
						}
					}
					dirs = dirs[1:]
				}
				if !tc.exists {
					require.Equal(t, []string{path.Join("/", filePath)}, files)
					require.Equal(t, original, readSource(), "failed merge must retain the entire original CSV")
				} else {
					require.Empty(t, files, "already uploaded file must be removed")
				}
			})
		})
	}
}

func TestMergeMainSkipsNonETLEntries(t *testing.T) {
	ctx := trace.Generate(context.Background())
	fs := testutil.NewETLFS()
	ts, err := time.Parse("2006-01-02 15:04:05", "2026-08-27 00:00:00")
	require.NoError(t, err)

	rootPath := dummyTable.PathBuilder.Build(
		dummyTable.Account,
		table.MergeLogTypeLogs,
		ts,
		dummyTable.Database,
		dummyTable.GetName(),
	)
	markerPath := rootPath + "/"
	nestedPath := path.Join(rootPath, "nested", "file")
	for _, filePath := range []string{markerPath, nestedPath} {
		require.NoError(t, fs.Write(ctx, fileservice.IOVector{FilePath: filePath}))
	}
	entries, err := fileservice.SortedList(fs.List(ctx, rootPath))
	require.NoError(t, err)
	require.Equal(t, []fileservice.DirEntry{
		{Name: "", IsDir: false, Size: 0},
		{Name: "nested", IsDir: true, Size: 0},
	}, entries)

	merge, err := NewMerge(ctx, "", WithFileService(fs), WithTable(dummyTable))
	require.NoError(t, err)
	require.NoError(t, merge.Main(ctx))

	for _, filePath := range []string{markerPath, nestedPath} {
		_, err = fs.StatFile(ctx, filePath)
		require.NoError(t, err)
	}
}

func TestIsETLFile(t *testing.T) {
	tests := []struct {
		name     string
		filePath string
		want     bool
	}{
		{name: "csv", filePath: "rawlog.csv", want: true},
		{name: "tae", filePath: "rawlog.tae", want: true},
		{name: "folder marker", filePath: "rawlog/", want: false},
		{name: "folder marker name", filePath: "rawlog", want: false},
		{name: "empty marker name", filePath: "", want: false},
		{name: "extension is not suffix", filePath: "rawlog.csv.tmp", want: false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			require.Equal(t, tt.want, isETLFile(tt.filePath))
		})
	}
}

func TestCreateCronTask(t *testing.T) {
	store := taskservice.NewMemTaskStorage()
	s := taskservice.NewTaskService(runtime.DefaultRuntime(), store)
	defer func() {
		assert.NoError(t, s.Close())
	}()
	ctx, cancel := context.WithTimeout(context.TODO(), time.Second*10)
	defer cancel()

	type args struct {
		ctx         context.Context
		executorID  task.TaskCode
		taskService taskservice.TaskService
	}
	tests := []struct {
		name    string
		args    args
		wantErr error
	}{
		{
			name: "name",
			args: args{
				ctx:         ctx,
				executorID:  1,
				taskService: s,
			},
			wantErr: nil,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := CreateCronTask(tt.args.ctx, "", tt.args.executorID, tt.args.taskService)
			require.Nil(t, got)
		})
	}
}

func TestNewMergeService(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.TODO(), time.Minute*5)
	defer cancel()
	fs := testutil.NewFS(t)
	t.Cleanup(func() { fs.Close(context.Background()) })

	type args struct {
		ctx  context.Context
		opts []MergeOption
	}
	tests := []struct {
		name  string
		args  args
		want  *Merge
		want1 bool
	}{
		{
			name: "normal",
			args: args{
				ctx:  ctx,
				opts: []MergeOption{WithFileService(fs), WithTable(dummyTable)},
			},
			want:  nil,
			want1: false,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, got1, err := NewMergeService(tt.args.ctx, "", tt.args.opts...)
			require.Nil(t, err)
			require.NotNil(t, got)
			require.Equal(t, tt.want1, got1)
		})
	}
}

func Test_newETLReader(t *testing.T) {
	ctx := trace.Generate(context.TODO())
	fs := testutil.NewETLFS()
	mp := getdummyMpool()
	require.NotNil(t, mp)

	type args struct {
		ctx  context.Context
		tbl  *table.Table
		fs   fileservice.FileService
		ext  string
		size int64
		mp   *mpool.MPool
	}
	tests := []struct {
		name string
		args args
		want ETLReader
	}{
		{
			name: "csv",
			args: args{
				ctx:  ctx,
				tbl:  dummyTable,
				fs:   fs,
				ext:  table.CsvExtension,
				size: 0,
				mp:   mp,
			},
			want: &ContentReader{},
		},
		{
			name: "tae",
			args: args{
				ctx:  ctx,
				tbl:  dummyTable,
				fs:   fs,
				ext:  table.TaeExtension,
				size: 0,
				mp:   mp,
			},
			want: &etl.TAEReader{},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			path, err := initSingleLogsFile(tt.args.ctx, tt.args.fs, tt.args.tbl, time.Now(), tt.args.ext)
			assert.Nil(t, err)
			got, err := newETLReader(tt.args.ctx, "", tt.args.tbl, tt.args.fs, path, tt.args.size, tt.args.mp)
			assert.Nil(t, err)
			assert.Equal(t, reflect.TypeOf(tt.want), reflect.TypeOf(got))
			defer got.Close()
		})
	}

	t.Run("missing CSV", func(t *testing.T) {
		got, err := newETLReader(ctx, "", dummyTable, fs, "missing.csv", 0, mp)
		require.Nil(t, got)
		require.True(t, moerr.IsMoErrCode(err, moerr.ErrFileNotFound))
	})

	t.Run("unsupported", func(t *testing.T) {
		filePath := "sys/logs/2026/08/27/rawlog/"
		got, err := newETLReader(ctx, "", dummyTable, fs, filePath, 0, mp)
		require.Nil(t, got)
		require.Error(t, err)
		require.True(t, moerr.IsMoErrCode(err, moerr.ErrNotSupported))
		require.ErrorContains(t, err, filePath)
	})
}

func TestInitMerge(t *testing.T) {
	type args struct {
		ctx context.Context
		SV  *config.ObservabilityParameters
	}
	tests := []struct {
		name    string
		args    args
		wantErr assert.ErrorAssertionFunc
	}{
		{
			name: "normal",
			args: args{
				ctx: context.TODO(),
				SV:  config.NewObservabilityParameters(),
			},
			wantErr: func(t assert.TestingT, err error, i ...interface{}) bool {
				if err != nil {
					t.Errorf("%v", i)
					return false
				}
				return true
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			tt.wantErr(t, InitMerge(tt.args.ctx, tt.args.SV), fmt.Sprintf("InitMerge(%v, %v)", tt.args.ctx, tt.args.SV))
		})
	}
}

func statementRecoveryTestTable() *table.Table {
	return &table.Table{Database: "system", Table: "statement_info", Columns: []table.Column{
		table.TextColumn("statement_id", ""), table.TextColumn("account_id", ""), table.TextColumn("request_at", ""), table.TextColumn("status", ""),
		table.TextColumn("statement", ""), table.TextColumn("error", ""), table.TextColumn("exec_plan", ""),
	}}
}

func TestMergeStatementInfoOversizedCSVRecovery(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	fs := testutil.NewFS(t)
	t.Cleanup(func() { fs.Close(context.Background()) })
	tbl := statementRecoveryTestTable()
	var content bytes.Buffer
	writer := csv.NewWriter(&content)
	require.NoError(t, writer.Write([]string{"id", "0", "2026-01-01 00:00:00", "Success", strings.Repeat("s", 65536), strings.Repeat("e", 65536), `{"plan":"` + strings.Repeat("p", 65536) + `"}`}))
	writer.Flush()
	require.NoError(t, writer.Error())
	filePath := "etl:sys/logs/oversized-statement-info.csv"
	require.NoError(t, fs.Write(ctx, fileservice.IOVector{FilePath: filePath, Entries: []fileservice.IOEntry{{Size: int64(content.Len()), Data: content.Bytes()}}}))
	oldProvider, oldBackoff := db_holder.GetOrInitDBConn, db_holder.DBConnErrCount
	t.Cleanup(func() { db_holder.GetOrInitDBConn = oldProvider; db_holder.DBConnErrCount = oldBackoff })
	db_holder.DBConnErrCount = db_holder.NewReConnectionBackOff(time.Minute, 100)
	merge, err := NewMerge(t.Context(), "", WithFileService(fs), WithTable(tbl))
	require.NoError(t, err)
	defer merge.Stop()
	merge.isRecordExisted = func(context.Context, []string, *table.Table, db_holder.DBConnProvider) (bool, error) {
		return false, nil
	}
	for _, fail := range []bool{true, false} {
		db, mock, err := sqlmock.New(sqlmock.QueryMatcherOption(sqlmock.QueryMatcherFunc(func(want, query string) error {
			if want != "load" {
				return sqlmock.QueryMatcherRegexp.Match(want, query)
			}
			const prefix = "LOAD DATA INLINE FORMAT='csv', DATA='"
			const suffix = "' INTO TABLE system.statement_info FIELDS TERMINATED BY ','"
			if !strings.HasPrefix(query, prefix) || !strings.HasSuffix(query, suffix) {
				return fmt.Errorf("unexpected LOAD envelope")
			}
			decoded, err := csv.NewReader(strings.NewReader(strings.TrimSuffix(strings.TrimPrefix(query, prefix), suffix))).ReadAll()
			if err != nil {
				return err
			}
			require.Len(t, decoded, 1)
			require.Equal(t, []string{"id", "0", "2026-01-01 00:00:00", "Success"}, decoded[0][:4])
			for _, value := range decoded[0][4:] {
				require.LessOrEqual(t, len(value), 65535)
			}
			require.True(t, strings.HasSuffix(decoded[0][4], db_holder.StatementInfoTruncationMarker))
			require.True(t, strings.HasSuffix(decoded[0][5], db_holder.StatementInfoTruncationMarker))
			var summary map[string]any
			require.NoError(t, json.Unmarshal([]byte(decoded[0][6]), &summary))
			require.Equal(t, true, summary["truncated"])
			require.Equal(t, float64(65547), summary["original_bytes"])
			if fail {
				cancel()
			}
			return nil
		})))
		require.NoError(t, err)
		defer db.Close()
		db_holder.GetOrInitDBConn = func(bool, bool) (*sql.DB, error) { return db, nil }
		mock.ExpectBegin()
		mock.ExpectQuery("SELECT mo_ctl").WillReturnRows(sqlmock.NewRows([]string{"lock"}).AddRow("OK"))
		mock.ExpectQuery("SELECT EXISTS").WithArgs("id", "Success", "2026-01-01 00:00:00", uint32(0)).WillReturnRows(sqlmock.NewRows([]string{"exists"}).AddRow(false))
		if fail {
			mock.ExpectExec("load").WillReturnError(errors.New("temporary DB failure"))
			mock.ExpectRollback()
			require.ErrorIs(t, merge.doMergeFiles(ctx, []*FileMeta{{FilePath: filePath}}), context.Canceled)
			_, err = fs.StatFile(t.Context(), filePath)
			require.NoError(t, err, "failed upload must retain original CSV")
			require.Eventually(t, func() bool { return mock.ExpectationsWereMet() == nil }, time.Second, time.Millisecond)
		} else {
			mock.ExpectExec("load").WillReturnResult(sqlmock.NewResult(0, 1))
			mock.ExpectCommit()
			require.NoError(t, merge.doMergeFiles(t.Context(), []*FileMeta{{FilePath: filePath}}))
			_, err = fs.StatFile(t.Context(), filePath)
			require.Error(t, err, "successful upload must remove source CSV")
			require.NoError(t, mock.ExpectationsWereMet())
		}
	}
}

func TestMergeStatementInfoRechecksAfterFence(t *testing.T) {
	ctx := t.Context()
	fs := testutil.NewFS(t)
	defer fs.Close(context.Background())
	data := []byte("id,0,2026-01-01 00:00:00,Success,select 1,,{}\n")
	filePath := "etl:sys/logs/late-commit.csv"
	require.NoError(t, fs.Write(ctx, fileservice.IOVector{FilePath: filePath, Entries: []fileservice.IOEntry{{Size: int64(len(data)), Data: data}}}))
	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	defer db.Close()
	oldProvider, oldBackoff := db_holder.GetOrInitDBConn, db_holder.DBConnErrCount
	defer func() { db_holder.GetOrInitDBConn = oldProvider; db_holder.DBConnErrCount = oldBackoff }()
	db_holder.GetOrInitDBConn = func(bool, bool) (*sql.DB, error) { return db, nil }
	db_holder.DBConnErrCount = db_holder.NewReConnectionBackOff(time.Minute, 100)
	mock.ExpectQuery("SELECT EXISTS").WithArgs("id", "Success", "2026-01-01 00:00:00", uint32(0)).WillReturnRows(sqlmock.NewRows([]string{"exists"}).AddRow(false))
	// The live writer commits between the advisory read and the fenced read.
	mock.ExpectBegin()
	mock.ExpectQuery("SELECT mo_ctl").WillReturnRows(sqlmock.NewRows([]string{"lock"}).AddRow("OK"))
	mock.ExpectQuery("SELECT EXISTS").WithArgs("id", "Success", "2026-01-01 00:00:00", uint32(0)).WillReturnRows(sqlmock.NewRows([]string{"exists"}).AddRow(true))
	mock.ExpectRollback()
	merge, err := NewMerge(ctx, "", WithFileService(fs), WithTable(statementRecoveryTestTable()))
	require.NoError(t, err)
	defer merge.Stop()
	require.NoError(t, merge.doMergeFiles(ctx, []*FileMeta{{FilePath: filePath}}))
	_, err = fs.StatFile(ctx, filePath)
	require.Error(t, err)
	require.NoError(t, mock.ExpectationsWereMet())
}
