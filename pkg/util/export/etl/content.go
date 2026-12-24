// Copyright 2024 Matrix Origin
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

package etl

import (
	"bytes"
	"context"
	"encoding/csv"
	"io"
	"strings"
	"time"

	_ "github.com/go-sql-driver/mysql"
	"github.com/google/uuid"
	"go.uber.org/zap"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/common/util"
	"github.com/matrixorigin/matrixone/pkg/logutil"
	db_holder "github.com/matrixorigin/matrixone/pkg/util/export/etl/db"
	"github.com/matrixorigin/matrixone/pkg/util/export/table"
	v2 "github.com/matrixorigin/matrixone/pkg/util/metric/v2"
)

var errBackOff = moerr.NewInternalErrorNoCtx("BackOff trigger")

var _ table.RowWriter = (*ContentWriter)(nil)
var _ table.BufferSettable = (*ContentWriter)(nil)
var _ table.BackOffSettable = (*ContentWriter)(nil)

// ContentWriter NO do gen op, just do the flush op.
type ContentWriter struct {
	ctx context.Context
	tbl *table.Table

	// formatter used in 'mode 1', more can see table.BufferSettable
	formatter Formatter

	// mode 1 & 2
	buf         *bytes.Buffer
	bufCallback func(*bytes.Buffer)

	// main flow
	sqlFlusher table.Flusher
	csvFlusher table.Flusher

	backoff table.BackOff
}

func NewContentWriter(ctx context.Context, tbl *table.Table, fileFlusher table.Flusher) *ContentWriter {
	return newContentWriter(ctx, tbl, fileFlusher, uuid.Nil, nil, nil, nil)
}

func NewMetricContentWriter(ctx context.Context, tbl *table.Table, fileFlusher table.Flusher, id uuid.UUID, origin *MetricOrigin, publishConfirmation func(context.Context) error, stopping <-chan struct{}) *ContentWriter {
	return newContentWriter(ctx, tbl, fileFlusher, id, origin, publishConfirmation, stopping)
}

func newContentWriter(ctx context.Context, tbl *table.Table, fileFlusher table.Flusher, id uuid.UUID, origin *MetricOrigin, publishConfirmation func(context.Context) error, stopping <-chan struct{}) *ContentWriter {
	sqlFlusher := NewSQLFlusher(tbl)
	sqlFlusher.metricBatchID = id
	sqlFlusher.metricOrigin = origin
	sqlFlusher.publishConfirmation = publishConfirmation
	sqlFlusher.metricCollectorStopping = stopping
	sqlFlusher.ctx = ctx
	return &ContentWriter{
		ctx: ctx,
		tbl: tbl,
		// buf dependent on SetContent to set.

		sqlFlusher: sqlFlusher,
		csvFlusher: NewFileContentFlusher(fileFlusher),
	}
}

// SetBuffer implements table.BufferSettable
func (c *ContentWriter) SetBuffer(buf *bytes.Buffer, callback func(buffer *bytes.Buffer)) {
	c.buf = buf
	c.bufCallback = callback
	if callback != nil {
		v2.TraceMOLoggerBufferCallbackSet.Inc()
	} else {
		v2.TraceMOLoggerBufferCallbackSetNil.Inc()
	}
}

// NeedBuffer implements table.BufferSettable
func (c *ContentWriter) NeedBuffer() bool { return true }

func (c *ContentWriter) SetupBackOff(backoff table.BackOff) {
	c.backoff = backoff
}

// WriteRow serialize the row into buffer
// It new a formatter to serialize the row.
func (c *ContentWriter) WriteRow(row *table.Row) error {
	if c.formatter == nil {
		c.formatter = NewContentFormatter(c.ctx, c.buf)
	}
	return c.formatter.WriteRow(row)
}

func (c *ContentWriter) GetContent() string {
	if c.buf == nil {
		return ""
	}
	return util.UnsafeBytesToString(c.buf.Bytes())
}

func (c *ContentWriter) GetContentLength() int {
	if c.buf == nil {
		return 0
	}
	return c.buf.Len()
}

func (c *ContentWriter) FlushAndClose() (n int, err error) {
	if c.buf == nil {
		return 0, nil
	}

	v2.TraceCollectorWritingQueueLength.Inc()
	// mode 1 of table.BufferSettable
	if c.formatter != nil {
		c.formatter.Flush()
	}

	// release op
	defer func() {
		v2.TraceCollectorWritingQueueLength.Dec()
		if c.bufCallback == nil {
			v2.TraceMOLoggerBufferNoCallback.Inc()
		} else {
			v2.TraceMOLoggerBufferCallback.Inc()
			// release the buf normally
			c.bufCallback(c.buf)
		}
		// nil all
		c.sqlFlusher = nil
		c.csvFlusher = nil
		c.formatter = nil
		c.bufCallback = nil
		c.buf = nil
	}()

	// main flow
	// Step 1/2: do sql flush.
	if c.backoff == nil || c.backoff.Count() {
		v2.TraceMOLoggerBufferLoopWriteSQL.Inc()
		n, err = c.sqlFlusher.FlushBuffer(c.buf)
	} else {
		// what situation wil run this loop
		// 1. metric collector has too much req in queue, ref metric_collector.go/mfsetETL.Count
		v2.TraceMOLoggerBufferLoopBackOff.Inc()
		// trigger csv flusher
		err = errBackOff
	}
	// Step 2/2: do csv flush, if sql failed.
	if err != nil {
		n, err = c.csvFlusher.FlushBuffer(c.buf)
		if err != nil {
			v2.TraceMOLoggerBufferWriteFailed.Inc()
			v2.TraceMOLoggerErrorFlushCounter.Inc()
			return 0, err
		} else {
			v2.TraceMOLoggerBufferWriteCSV.Inc()
		}
	} else {
		v2.TraceMOLoggerBufferWriteSQL.Inc()
	}

	return n, nil
}

var _ table.Flusher = (*SQLFlusher)(nil)

type SQLFlusher struct {
	ctx                     context.Context
	database                string
	table                   string
	columns                 []table.Column
	metricBatchID           uuid.UUID
	metricOrigin            *MetricOrigin
	publishConfirmation     func(context.Context) error
	metricCollectorStopping <-chan struct{}
}

func NewSQLFlusher(tbl *table.Table) *SQLFlusher {
	return &SQLFlusher{
		database: tbl.GetDatabase(),
		table:    tbl.GetName(),
		columns:  tbl.Columns,
	}
}

func (f *SQLFlusher) FlushBuffer(buf *bytes.Buffer) (int, error) {
	if f.metricBatchID != uuid.Nil {
		if buf.Len() == 0 {
			return 0, nil
		}
		return 0, f.flushMetricBatch(f.ctx, buf.Bytes(), f.metricBatchID, db_holder.MetricFilePublication{}, true)
	}

	forceNewConn := !db_holder.DBConnErrCount.Check()
	conn, err := db_holder.GetOrInitDBConn(forceNewConn, true)
	if err != nil {
		v2.TraceMOLoggerErrorConnDBCounter.Inc()
		_ = db_holder.DBConnErrCount.Count()
		return 0, err
	}
	if err = conn.Ping(); err != nil {
		v2.TraceMOLoggerErrorPingDBCounter.Inc()
		_ = db_holder.DBConnErrCount.Count()
		return 0, err
	}

	loadSQL := f.loadSQL(buf.Bytes(), true)
	if db_holder.IsStatementInfo(f.database, f.table) {
		first, readErr := csv.NewReader(bytes.NewReader(buf.Bytes())).Read()
		if readErr == io.EOF {
			return 0, nil
		}
		if readErr != nil {
			return 0, readErr
		}
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		err = db_holder.WriteStatementBatch(ctx, conn, first, f.columns, loadSQL)
	} else {
		_, err = conn.Exec(loadSQL)
	}
	if err != nil {
		_ = db_holder.DBConnErrCount.Count()
	} else {
		db_holder.DBConnErrCount.Reset()
	}
	return 0, err
}

const loadInlineCSVPrefix = "LOAD DATA INLINE FORMAT='csv', DATA='"

func (f *SQLFlusher) loadSuffix() string {
	return "' INTO TABLE " + f.database + "." + f.table + " FIELDS TERMINATED BY ','"
}

func needsInlineSQLEscape(c byte, escapeBackslashes bool) bool {
	return c == '\'' || (escapeBackslashes && c == '\\')
}

func countInlineSQLEscapes(src []byte, escapeBackslashes bool) int {
	extraEscapes := 0
	for _, c := range src {
		if needsInlineSQLEscape(c, escapeBackslashes) {
			extraEscapes++
		}
	}

	return extraEscapes
}

func (f *SQLFlusher) loadSQL(src []byte, escapeBackslashes bool) string {
	suffix := f.loadSuffix()
	var loadSQL strings.Builder
	loadSQL.Grow(len(loadInlineCSVPrefix) + len(src) + countInlineSQLEscapes(src, escapeBackslashes) + len(suffix))
	loadSQL.WriteString(loadInlineCSVPrefix)
	for i := 0; i < len(src); i++ {
		c := src[i]
		if needsInlineSQLEscape(c, escapeBackslashes) {
			loadSQL.WriteByte(c)
		}
		loadSQL.WriteByte(c)
	}
	loadSQL.WriteString(suffix)
	loadSQLStr := loadSQL.String()
	v2.TraceMOLoggerExportSqlHistogram.Observe(float64(len(loadSQLStr)))

	if len(loadSQLStr) > 10*mpool.MB {
		logutil.Info("generate req sql", zap.String("type", f.table), zap.Int("csv", len(src)), zap.Int("sql", len(loadSQLStr)))
	}
	return loadSQLStr
}

var _ table.Flusher = (*FileFlusher)(nil)

type FileFlusher struct {
	writer table.Flusher
}

func NewFileContentFlusher(writer table.Flusher) *FileFlusher {
	return &FileFlusher{
		writer: writer,
	}
}

func (f *FileFlusher) FlushBuffer(buf *bytes.Buffer) (int, error) {
	return f.writer.FlushBuffer(buf)
}

type Formatter interface {
	WriteRow(*table.Row) error
	Flush()
}

// ContentFormatter common File Format
type ContentFormatter struct {
	Formatter
}

func NewContentFormatter(ctx context.Context, buf *bytes.Buffer) Formatter {
	w := db_holder.NewCSVWriterWithBuffer(ctx, buf)
	return &ContentFormatter{
		Formatter: w,
	}
}
