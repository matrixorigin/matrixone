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
	"io"
	"sync"
	"time"

	"github.com/google/uuid"

	"github.com/matrixorigin/matrixone/pkg/fileservice"
	"github.com/matrixorigin/matrixone/pkg/util/export/etl"
	"github.com/matrixorigin/matrixone/pkg/util/export/table"
	v2 "github.com/matrixorigin/matrixone/pkg/util/metric/v2"
)

var _ table.RowWriter = (*reactWriter)(nil)
var _ table.AfterWrite = (*reactWriter)(nil)
var _ table.BufferSettable = (*reactWriter)(nil)

// reactWriter implement table.AfterWrite, it can react before/after FlushAndClose
type reactWriter struct {
	ctx context.Context
	w   table.RowWriter
	// implement table.BufferSettable
	setter table.BufferSettable

	// implement AfterWrite
	afters []table.AckHook
}

func newWriter(ctx context.Context, w table.RowWriter) *reactWriter {
	var setter table.BufferSettable = nil
	if s, ok := w.(table.BufferSettable); ok && s.NeedBuffer() {
		setter = s
	}
	return &reactWriter{
		ctx: ctx,
		w:   w,
		// implement table.BufferSettable
		setter: setter,
	}
}

func (rw *reactWriter) WriteRow(row *table.Row) error {
	return rw.w.WriteRow(row)
}

func (rw *reactWriter) GetContent() string {
	return rw.w.GetContent()
}

func (rw *reactWriter) GetContentLength() int { return rw.w.GetContentLength() }

func (rw *reactWriter) FlushAndClose() (int, error) {
	n, err := rw.w.FlushAndClose()
	if err == nil {
		for _, hook := range rw.afters {
			hook(rw.ctx)
		}
		v2.TraceMOLoggerBufferReactWrite.Inc()
	} else {
		v2.TraceMOLoggerBufferReactWriteFailed.Inc()
	}
	// cleanup rw.afters
	for idx := range rw.afters {
		rw.afters[idx] = nil
	}
	rw.afters = nil
	return n, err
}

func (rw *reactWriter) SetBuffer(buf *bytes.Buffer, callback func(*bytes.Buffer)) {
	v2.TraceMOLoggerBufferSetCallBack.Inc()
	if callback == nil {
		v2.TraceMOLoggerBufferSetCallBackNil.Inc()
	}
	rw.setter.SetBuffer(buf, callback)
}

func (rw *reactWriter) NeedBuffer() bool { return rw.setter != nil }

func (rw *reactWriter) SetupBackOff(backoff table.BackOff) {
	if s, ok := rw.w.(table.BackOffSettable); ok {
		s.SetupBackOff(backoff)
	}
}

func (rw *reactWriter) AddAfter(hook table.AckHook) {
	rw.afters = append(rw.afters, hook)
}

type metricWriterFactory struct {
	table.WriterFactory
	fs         fileservice.FileService
	enableSQL  bool
	publishers sync.Map
}

// DrainMetricUploads retries accepted uploads within the caller's deadline.
func (f *metricWriterFactory) DrainMetricUploads(ctx context.Context, account, tableName string) error {
	value, ok := f.publishers.Load([2]string{account, tableName})
	if !ok {
		return nil
	}
	writer := metricFileWriter{fs: f.fs, publisher: value.(*metricPublisher)}
	return writer.drain(ctx, nil)
}

// DrainMetricCollector watches storage progress while the stopped collector
// hands off the rest of its batches, then waits for those uploads to finish.
func (f *metricWriterFactory) DrainMetricCollector(ctx context.Context, account, tableName string, submitted <-chan struct{}) error {
	writer := metricFileWriter{fs: f.fs, publisher: f.metricPublisher(account, tableName)}
	return writer.drain(ctx, submitted)
}

// GetMetricCollectorRowWriter lets the collector hand off fallback CSV
// ownership after bounded admission. Other callers still wait for storage.
func (f *metricWriterFactory) GetMetricCollectorRowWriter(ctx, collectorCtx context.Context, stopping <-chan struct{}, account string, tbl *table.Table, ts time.Time) table.RowWriter {
	if !tbl.UsesMetricBatchReceipt() {
		return f.GetRowWriter(ctx, account, tbl, ts)
	}
	if !f.enableSQL {
		stopping = nil
	}
	return f.metricRowWriter(ctx, collectorCtx, stopping, account, tbl, ts)
}

func (f *metricWriterFactory) metricPublisher(account, tableName string) *metricPublisher {
	key := [2]string{account, tableName}
	published, ok := f.publishers.Load(key)
	if !ok {
		published, _ = f.publishers.LoadOrStore(key, newMetricPublisher(f.enableSQL))
	}
	return published.(*metricPublisher)
}

func (f *metricWriterFactory) metricRowWriter(ctx, collectorCtx context.Context, stopping <-chan struct{}, account string, tbl *table.Table, ts time.Time) table.RowWriter {
	// Keep each independently scheduled table/account in its own stream.
	publisher := f.metricPublisher(account, tbl.Table)
	batchID := uuid.New()
	file := &metricFileWriter{
		ctx: ctx, fs: f.fs,
		path:      table.SequencedMetricBatchLogPath(account, tbl, ts, batchID),
		publisher: publisher, collectorCtx: collectorCtx, stopping: stopping,
	}
	cw := etl.NewCSVWriter(ctx, file)
	if !f.enableSQL {
		return newWriter(ctx, cw)
	}
	writer := newWriter(ctx, etl.NewMetricContentWriter(ctx, tbl, cw, batchID, publisher.origin, file.publishConfirmation, stopping))
	if collectorCtx != nil {
		// A successful SQL write can advance the collector without uploading
		// anything. The hook also observes successful fallback handoffs.
		writer.AddAfter(func(context.Context) { publisher.recordHandoff() })
	}
	return writer
}

func GetWriterFactory(fs fileservice.FileService, nodeUUID, nodeType string, enableSqlWriter bool) table.WriterFactory {
	cfg := table.FilePathCfg{NodeUUID: nodeUUID, NodeType: nodeType, Extension: table.CsvExtension}
	result := &metricWriterFactory{fs: fs, enableSQL: enableSqlWriter}
	factory := func(ctx context.Context, account string, tbl *table.Table, ts time.Time) table.RowWriter {
		if tbl.UsesMetricBatchReceipt() {
			return result.metricRowWriter(ctx, nil, nil, account, tbl, ts)
		}
		filePath := cfg.LogsFilePathFactory(account, tbl, ts)
		cw := etl.NewCSVWriter(ctx, etl.NewFSWriter(ctx, fs, etl.WithFilePath(filePath)))
		if enableSqlWriter {
			return newWriter(ctx, etl.NewContentWriter(ctx, tbl, cw))
		}
		return newWriter(ctx, cw)
	}

	bufferWriterFactory := func(ctx context.Context, filepath string) io.WriteCloser {
		return etl.NewBufWriter(ctx, etl.NewFSWriter(ctx, fs, etl.WithFilePath(filepath)))
	}

	result.WriterFactory = table.NewWriterFactoryGetter(factory, bufferWriterFactory)
	return result
}
