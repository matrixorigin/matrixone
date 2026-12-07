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

package mometric

import (
	"bytes"
	"context"
	"fmt"
	"math"
	"runtime"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/logutil"
	pb "github.com/matrixorigin/matrixone/pkg/pb/metric"
	bp "github.com/matrixorigin/matrixone/pkg/util/batchpipe"
	"github.com/matrixorigin/matrixone/pkg/util/export/table"
	ie "github.com/matrixorigin/matrixone/pkg/util/internalExecutor"
	v2 "github.com/matrixorigin/matrixone/pkg/util/metric/v2"
)

const CHAN_CAPACITY = 10000

type MetricCollector interface {
	SendMetrics(context.Context, []*pb.MetricFamily) error
	Start(context.Context) bool
	Stop(graceful bool) (<-chan struct{}, bool)
}

type collectorOpts struct {
	// if a MetricFamily has `metricThreshold` Metrics or more
	// it deserves a flush operation
	metricThreshold int
	// if a RawHist MetricFamily has `sampleThreshold` Samples or more
	// it deserves a flush operation
	sampleThreshold int
	// if we can't flush a MetricFamily for the reason of `metricThreshold` or `sampleThreshold`
	// after `flushInterval`, we will flush it anyway
	flushInterval time.Duration
	// the number of goroutines to execute insert into sql, default is runtime.NumCPU()
	sqlWorkerNum int
}

func defaultCollectorOpts() collectorOpts {
	var defaultSqlWorkerNum = int(math.Ceil(float64(runtime.NumCPU()) * 0.1))
	return collectorOpts{
		metricThreshold: 1000,
		sampleThreshold: 4096,
		flushInterval:   15 * time.Second,
		sqlWorkerNum:    defaultSqlWorkerNum,
	}
}

type collectorOpt interface {
	ApplyTo(*collectorOpts)
}

type WithMetricThreshold int

func (x WithMetricThreshold) ApplyTo(o *collectorOpts) {
	o.metricThreshold = int(x)
}

type WithSampleThreshold int

func (x WithSampleThreshold) ApplyTo(o *collectorOpts) {
	o.sampleThreshold = int(x)
}

type WithSqlWorkerNum int

func (x WithSqlWorkerNum) ApplyTo(o *collectorOpts) {
	o.sqlWorkerNum = int(x)
}

type WithFlushInterval time.Duration

func (x WithFlushInterval) ApplyTo(o *collectorOpts) {
	o.flushInterval = time.Duration(x)
}

var _ MetricCollector = (*metricCollector)(nil)

type metricCollector struct {
	*bp.BaseBatchPipe[*pb.MetricFamily, string]
	ieFactory func() ie.InternalExecutor
	opts      collectorOpts
}

func newMetricCollector(factory func() ie.InternalExecutor, opts ...collectorOpt) MetricCollector {
	initOpts := defaultCollectorOpts()
	for _, o := range opts {
		o.ApplyTo(&initOpts)
	}
	c := &metricCollector{
		ieFactory: factory,
		opts:      initOpts,
	}
	base := bp.NewBaseBatchPipe[*pb.MetricFamily, string](c, bp.PipeWithBatchWorkerNum(c.opts.sqlWorkerNum))
	c.BaseBatchPipe = base
	return c
}

func (c *metricCollector) SendMetrics(ctx context.Context, mfs []*pb.MetricFamily) error {
	for _, mf := range mfs {
		if err := c.SendItem(ctx, mf); err != nil {
			return err
		}
	}
	return nil
}

func (c *metricCollector) NewItemBatchHandler(ctx context.Context) func(batch string) {
	exec := c.ieFactory()
	exec.ApplySessionOverride(ie.NewOptsBuilder().Database(MetricDBConst).Internal(true).Finish())
	return func(batch string) {
		if err := exec.Exec(ctx, batch, ie.NewOptsBuilder().Finish()); err != nil {
			logutil.Errorf("[Metric] insert error. sql: %s; err: %v", batch, err)
		}
	}
}

func (c *metricCollector) NewItemBuffer(_ string) bp.ItemBuffer[*pb.MetricFamily, string] {
	return &mfset{
		Reminder:        bp.NewConstantClock(c.opts.flushInterval),
		metricThreshold: c.opts.metricThreshold,
		sampleThreshold: c.opts.sampleThreshold,
	}
}

type mfset struct {
	bp.Reminder
	mfs             []*pb.MetricFamily
	typ             pb.MetricType
	rows            int // how many buffered rows
	metricThreshold int // haw many rows should be flushed as a batch
	sampleThreshold int // treat rawhist samples differently because it has higher generate rate
}

func (s *mfset) Add(mf *pb.MetricFamily) {
	if s.typ == mf.GetType() {
		s.typ = mf.GetType()
	}
	switch s.typ {
	case pb.MetricType_COUNTER, pb.MetricType_GAUGE:
		s.rows += len(mf.Metric)
	case pb.MetricType_RAWHIST:
		for _, m := range mf.Metric {
			s.rows += len(m.RawHist.Samples)
		}
	}
	s.mfs = append(s.mfs, mf)
}

func (s *mfset) ShouldFlush() bool {
	switch s.typ {
	case pb.MetricType_COUNTER, pb.MetricType_GAUGE:
		return s.rows > s.metricThreshold
	case pb.MetricType_RAWHIST:
		return s.rows > s.sampleThreshold
	default:
		return false
	}
}

func (s *mfset) Reset() {
	s.mfs = s.mfs[:0]
	s.typ = pb.MetricType_COUNTER // 0
	s.rows = 0
	s.RemindReset()
}

func (s *mfset) IsEmpty() bool {
	return len(s.mfs) == 0
}

// GetBatch
// getSql extracts a insert sql from a set of MetricFamily. the bytes.Buffer is
// used to mitigate memory allocation
func (s *mfset) GetBatch(ctx context.Context, buf *bytes.Buffer) string {
	buf.Reset()
	buf.WriteString(fmt.Sprintf("insert into %s.%s values ", MetricDBConst, s.mfs[0].GetName()))
	lblsBuf := new(bytes.Buffer)
	writeValues := func(t string, v float64, lbls string) {
		buf.WriteString("(")
		buf.WriteString(fmt.Sprintf("%q, %f", t, v))
		buf.WriteString(lbls)
		buf.WriteString("),")
	}
	for _, mf := range s.mfs {
		for _, metric := range mf.Metric {
			// reserved labels
			lblsBuf.WriteString(fmt.Sprintf(",%q,%q", mf.GetNode(), mf.GetRole()))
			// custom labels
			for _, lbl := range metric.Label {
				lblsBuf.WriteString(",\"")
				lblsBuf.WriteString(lbl.GetValue())
				lblsBuf.WriteRune('"')
			}
			lbls := lblsBuf.String()
			lblsBuf.Reset()

			switch mf.GetType() {
			case pb.MetricType_COUNTER:
				time := localTimeStr(metric.GetCollecttime())
				writeValues(time, metric.Counter.GetValue(), lbls)
			case pb.MetricType_GAUGE:
				time := localTimeStr(metric.GetCollecttime())
				writeValues(time, metric.Gauge.GetValue(), lbls)
			case pb.MetricType_RAWHIST:
				for _, sample := range metric.RawHist.Samples {
					time := localTimeStr(sample.GetDatetime())
					writeValues(time, sample.GetValue(), lbls)
				}
			default:
				panic(fmt.Sprintf("unsupported metric type %v", mf.GetType()))
			}
		}
	}
	sql := buf.String()
	// metric has at least one row, so we can remove the tail comma safely
	sql = sql[:len(sql)-1]
	return sql
}

var _ MetricCollector = (*metricFSCollector)(nil)

type metricCollectorPipe struct {
	*bp.BaseBatchPipe[*pb.MetricFamily, *table.RowRequest]
	ctx    context.Context
	cancel context.CancelFunc
}

func (p *metricCollectorPipe) start(parent context.Context) bool {
	ctx, cancel := context.WithCancel(parent)
	if !p.Start(ctx) {
		cancel()
		return false
	}
	p.ctx, p.cancel = ctx, cancel
	return true
}

type metricFSCollector struct {
	lifecycleMu   sync.Mutex
	metricPipe    metricCollectorPipe
	cuPipe        metricCollectorPipe
	stopping      <-chan struct{}
	beginStop     context.CancelFunc
	writerFactory table.WriterFactory
	opts          collectorOpts
}

func (c *metricFSCollector) Start(ctx context.Context) bool {
	c.lifecycleMu.Lock()
	defer c.lifecycleMu.Unlock()
	if !c.metricPipe.start(ctx) {
		return false
	}
	c.cuPipe.start(ctx)
	stopping, beginStop := context.WithCancel(context.Background())
	c.stopping, c.beginStop = stopping.Done(), beginStop
	return true
}

func (c *metricFSCollector) Stop(graceful bool) (<-chan struct{}, bool) {
	c.lifecycleMu.Lock()
	defer c.lifecycleMu.Unlock()
	if c.beginStop == nil {
		return nil, false
	}
	if graceful {
		// Close SQL admission before either pipe flushes its queued batches.
		// In-flight SQL retains its existing connection/transaction deadline.
		c.beginStop()
	}
	c.beginStop = nil
	metricDone, stopped := c.metricPipe.Stop(graceful)
	if !stopped {
		return nil, false
	}
	cuDone, _ := c.cuPipe.Stop(graceful)
	metricPipe, cuPipe := c.metricPipe, c.cuPipe
	if !graceful {
		metricPipe.cancel()
		cuPipe.cancel()
	}
	drainer, _ := c.writerFactory.(interface {
		DrainMetricCollector(context.Context, string, string, <-chan struct{}) error
	})
	waitAndDrain := func(tbl *table.Table, pipe metricCollectorPipe, pipeDone <-chan struct{}) {
		if graceful && drainer != nil {
			// Watch persistence while batches are still being handed off.
			// Cancel this table's workers if storage has stopped making progress.
			if err := drainer.DrainMetricCollector(pipe.ctx, tbl.Account, tbl.Table, pipeDone); err != nil {
				pipe.cancel()
				logutil.Errorf("[Metric] could not drain %s collector and uploads: %v", tbl.Table, err)
			}
		}
		<-pipeDone
		pipe.cancel()
	}
	done := make(chan struct{})
	var drains sync.WaitGroup
	drains.Go(func() { waitAndDrain(SingleMetricTable, metricPipe, metricDone) })
	drains.Go(func() { waitAndDrain(SqlStatementCUTable, cuPipe, cuDone) })
	go func() {
		drains.Wait()
		close(done)
	}()
	return done, true
}

func (c *metricFSCollector) SendMetrics(ctx context.Context, mfs []*pb.MetricFamily) error {
	var sendErr error
	for _, mf := range mfs {
		pipe, destination := c.metricPipe.BaseBatchPipe, SingleMetricTable.GetName()
		if mf.GetName() == SqlStatementCUTable.GetName() {
			pipe, destination = c.cuPipe.BaseBatchPipe, SqlStatementCUTable.GetName()
		}
		if err := pipe.SendItem(ctx, mf); err != nil {
			if err == bp.ErrItemQueueFull {
				v2.GetTraceCollectorDiscardItemCounter(destination).Inc()
			}
			if sendErr == nil {
				sendErr = err
			}
		}
	}
	return sendErr
}

const (
	metricItemQueueCapacity  = 256
	metricBatchQueueCapacity = 2 // CSV writers may allocate MiB-sized buffers.
	metricFamiliesPerBatch   = 64
)

func newMetricFSCollector(writerFactory table.WriterFactory, opts ...collectorOpt) MetricCollector {
	initOpts := defaultCollectorOpts()
	for _, o := range opts {
		o.ApplyTo(&initOpts)
	}
	c := &metricFSCollector{
		writerFactory: writerFactory,
		opts:          initOpts,
	}
	newPipe := func(tbl *table.Table) *bp.BaseBatchPipe[*pb.MetricFamily, *table.RowRequest] {
		return bp.NewBaseBatchPipe[*pb.MetricFamily, *table.RowRequest](c,
			// A concurrent batch can take the fallback path while SQL is busy.
			bp.PipeWithBatchWorkerNum(max(2, c.opts.sqlWorkerNum)),
			bp.PipeWithBoundedQueues{Items: metricItemQueueCapacity, Batches: metricBatchQueueCapacity},
			bp.PipeWithItemNameFormatter(func(bp.HasName) string { return tbl.GetName() }),
		)
	}
	// Each table has its own publisher. Give it independent queues and
	// workers so a saturated publisher cannot stall the other table.
	c.metricPipe.BaseBatchPipe = newPipe(SingleMetricTable)
	c.cuPipe.BaseBatchPipe = newPipe(SqlStatementCUTable)
	return c
}

func (c *metricFSCollector) NewItemBatchHandler(context.Context) func(*table.RowRequest) {
	return func(batch *table.RowRequest) {
		if batch == nil {
			return
		}
		if _, err := batch.Handle(); err != nil {
			logutil.Errorf("[Metric] failed to write, err: %v", err)
		}
	}
}

const bufferInitSize = 128 * mpool.KB
const backOffThreshold = mpool.MB / bufferInitSize

func (c *metricFSCollector) NewItemBuffer(name string) bp.ItemBuffer[*pb.MetricFamily, *table.RowRequest] {
	tbl := SingleMetricTable
	if name == SqlStatementCUTable.GetName() {
		tbl = SqlStatementCUTable
	}
	return &mfsetETL{
		table: tbl,
		mfset: mfset{
			Reminder:        bp.NewConstantClock(c.opts.flushInterval),
			metricThreshold: c.opts.metricThreshold,
			sampleThreshold: c.opts.sampleThreshold,
		},
		collector: c,
		// for backoff strategy
		bufferPool:             &sync.Pool{New: func() any { return bytes.NewBuffer(make([]byte, 0, bufferInitSize)) }},
		bufferBackOffThreshold: backOffThreshold,
	}
}

type mfsetETL struct {
	mfset
	collector *metricFSCollector
	table     *table.Table
	// bufferPool adapt backoff strategy
	bufferPool  *sync.Pool
	bufferCount atomic.Int32
	// bufferBackOffThreshold check backoff case.
	bufferBackOffThreshold int32
}

func (s *mfsetETL) Reset() {
	clear(s.mfs)
	s.mfset.Reset()
}

func (s *mfsetETL) ShouldFlush() bool {
	return len(s.mfs) >= metricFamiliesPerBatch || s.mfset.ShouldFlush()
}

// GetBatch builds one request for this buffer's destination table.
func (s *mfsetETL) GetBatch(ctx context.Context, _ *bytes.Buffer) *table.RowRequest {
	ts := time.Now()
	row := s.table.GetRow(ctx)
	defer row.Free()
	var writer table.RowWriter
	writeValues := func() {
		if writer == nil {
			factory := s.collector.writerFactory
			if submitter, ok := factory.(interface {
				GetMetricCollectorRowWriter(context.Context, context.Context, <-chan struct{}, string, *table.Table, time.Time) table.RowWriter
			}); ok {
				s.collector.lifecycleMu.Lock()
				uploadCtx := s.collector.metricPipe.ctx
				if s.table == SqlStatementCUTable {
					uploadCtx = s.collector.cuPipe.ctx
				}
				stopping := s.collector.stopping
				s.collector.lifecycleMu.Unlock()
				writer = submitter.GetMetricCollectorRowWriter(ctx, uploadCtx, stopping, row.GetAccount(), s.table, ts)
			} else {
				writer = factory.GetRowWriter(ctx, row.GetAccount(), s.table, ts)
			}
			if setter, ok := writer.(table.BufferSettable); ok && setter.NeedBuffer() {
				setter.SetBuffer(s.getBuffer(), s.putBuffer)
			}
		}
		_ = writer.WriteRow(row)
	}

	for _, mf := range s.mfs {
		for _, metric := range mf.Metric {
			// reserved labels
			row.Reset()
			// table `metric` NEED column `metric_name`
			// table `sql_statement_cu` NO column `metric_name`
			if s.table == SingleMetricTable {
				row.SetColumnVal(metricNameColumn, table.StringField(mf.GetName()))
				// Extract account_id from labels for SingleMetricTable
				var accountId uint32 = 0
				for _, lbl := range metric.Label {
					if lbl.GetName() == "account_id" {
						if parsedId, err := strconv.ParseUint(lbl.GetValue(), 10, 32); err == nil {
							accountId = uint32(parsedId)
						}
						break
					}
				}
				row.SetColumnVal(metricAccountIdColumn, table.Uint32Field(accountId))
			}
			row.SetColumnVal(metricNodeColumn, table.StringField(mf.GetNode()))
			row.SetColumnVal(metricRoleColumn, table.StringField(mf.GetRole()))
			// custom labels
			for _, lbl := range metric.Label {
				// Skip account_id label - it's handled separately for SingleMetricTable only
				// SqlStatementCUTable doesn't have account_id column
				if lbl.GetName() == "account_id" {
					continue
				}
				row.SetVal(lbl.GetName(), table.StringField(lbl.GetValue()))
			}

			switch mf.GetType() {
			case pb.MetricType_COUNTER:
				time := localTime(metric.GetCollecttime())
				row.SetColumnVal(metricCollectTimeColumn, table.TimeField(time))
				row.SetColumnVal(metricValueColumn, table.Float64Field(metric.Counter.GetValue()))
				writeValues()
			case pb.MetricType_GAUGE:
				time := localTime(metric.GetCollecttime())
				row.SetColumnVal(metricCollectTimeColumn, table.TimeField(time))
				row.SetColumnVal(metricValueColumn, table.Float64Field(metric.Gauge.GetValue()))
				writeValues()
			case pb.MetricType_RAWHIST:
				for _, sample := range metric.RawHist.Samples {
					time := localTime(sample.GetDatetime())
					row.SetColumnVal(metricCollectTimeColumn, table.TimeField(time))
					row.SetColumnVal(metricValueColumn, table.Float64Field(sample.GetValue()))
					writeValues()
				}
			default:
				panic(moerr.NewInternalErrorf(ctx, "unsupported metric type %v", mf.GetType()))
			}
		}
	}

	if writer == nil {
		return nil
	}
	return table.NewRowRequest(writer, s)
}

func localTime(value int64) time.Time {
	return time.UnixMicro(value).In(time.Local)
}

func localTimeStr(value int64) string {
	return time.UnixMicro(value).In(time.Local).Format("2006-01-02 15:04:05.000000")
}

func (s *mfsetETL) getBuffer() *bytes.Buffer {
	v2.TraceMOLoggerBufferMetricAlloc.Inc()
	s.bufferCount.Add(1)
	return s.bufferPool.Get().(*bytes.Buffer)
}
func (s *mfsetETL) putBuffer(b *bytes.Buffer) {
	b.Reset()
	s.bufferPool.Put(b)
	v2.TraceMOLoggerBufferMetricFree.Inc()
	v2.TraceCollectorContentQueueLengthMetric.Inc()
	s.bufferCount.Add(-1)
}

var _ table.BackOff = (*mfsetETL)(nil)

// Count implement table.BackOff
func (s *mfsetETL) Count() bool {
	return s.bufferCount.Load() <= s.bufferBackOffThreshold
}
