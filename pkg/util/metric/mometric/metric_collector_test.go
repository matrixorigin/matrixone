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
	"cmp"
	"context"
	"encoding/binary"
	"encoding/csv"
	"errors"
	"fmt"
	"path"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/DATA-DOG/go-sqlmock"
	"github.com/google/uuid"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/fileservice"
	pb "github.com/matrixorigin/matrixone/pkg/pb/metric"
	"github.com/matrixorigin/matrixone/pkg/util/export"
	"github.com/matrixorigin/matrixone/pkg/util/export/etl"
	dbholder "github.com/matrixorigin/matrixone/pkg/util/export/etl/db"
	"github.com/matrixorigin/matrixone/pkg/util/export/table"
	ie "github.com/matrixorigin/matrixone/pkg/util/internalExecutor"
	"github.com/matrixorigin/matrixone/pkg/util/metric"
	"github.com/stretchr/testify/require"
)

func init() {
	metric.RegisterSubSystem(&metric.SubSystem{Name: "m1", Comment: "m1 test metric", SupportUserAccess: false})
	metric.RegisterSubSystem(&metric.SubSystem{Name: "m2", Comment: "m2 test metric", SupportUserAccess: false})
}

type dummySqlExecutor struct {
	opts ie.SessionOverrideOptions
	ch   chan<- string
}

func (e *dummySqlExecutor) ApplySessionOverride(opts ie.SessionOverrideOptions) {
	e.opts = opts
}

func (e *dummySqlExecutor) Exec(ctx context.Context, sql string, opts ie.SessionOverrideOptions) error {
	select {
	case e.ch <- sql:
	default:
	}
	return nil
}

func (e *dummySqlExecutor) Query(ctx context.Context, sql string, opts ie.SessionOverrideOptions) ie.InternalExecResult {
	return nil
}

func newExecutorFactory(sqlch chan string) func() ie.InternalExecutor {
	return func() ie.InternalExecutor {
		return &dummySqlExecutor{
			opts: ie.NewOptsBuilder().Finish(),
			ch:   sqlch,
		}
	}
}

func TestCollectorOpts(t *testing.T) {
	c := newMetricCollector(
		nil, // this nil pointer won't be touched when SqlWorkerNum is set to 0
		WithFlushInterval(time.Second),
		WithMetricThreshold(3),
		WithSampleThreshold(10),
		WithSqlWorkerNum(0),
	).(*metricCollector)
	o := c.opts
	if o.flushInterval != time.Second || o.metricThreshold != 3 || o.sampleThreshold != 10 {
		t.Errorf("collectorOpts doesn't apply correctly")
	}
}

func TestCollector(t *testing.T) {
	sqlch := make(chan string, 100)
	factory := newExecutorFactory(sqlch)
	collector := newMetricCollector(factory, WithFlushInterval(time.Hour), WithMetricThreshold(2),
		WithSqlWorkerNum(1))
	ctx, cancel := context.WithCancel(context.Background())
	var stopCh <-chan struct{}
	waitForStop := func() bool {
		select {
		case <-stopCh:
			return true
		case <-time.After(3 * time.Second):
			return false
		}
	}
	t.Cleanup(func() {
		cancel()
		if stopCh == nil {
			stopCh, _ = collector.Stop(false)
		}
		if stopCh != nil && !waitForStop() {
			t.Error("collector cleanup did not finish")
		}
	})
	if !collector.Start(ctx) {
		t.Fatal("collector did not start")
	}
	names := []string{"m1", "m2"}
	nodes := []string{"e669d136-24f3-11ed-ba8c-d6aee46d73fa", "e9b89520-24f3-11ed-ba8c-d6aee46d73fa"}
	roles := []string{"ping", "pong"}
	ts := time.Now().UnixMicro()
	if err := collector.SendMetrics(ctx, []*pb.MetricFamily{
		{Name: names[0], Type: pb.MetricType_COUNTER, Node: nodes[0], Role: roles[0], Metric: []*pb.Metric{
			{
				Counter: &pb.Counter{Value: 12.0}, Collecttime: ts,
			},
		}},
		{Name: names[1], Type: pb.MetricType_RAWHIST, Metric: []*pb.Metric{
			{
				Label:   []*pb.LabelPair{{Name: "type", Value: "select"}, {Name: "account", Value: "user"}},
				RawHist: &pb.RawHist{Samples: []*pb.Sample{{Datetime: ts, Value: 12.0}, {Datetime: ts, Value: 12.0}}},
			},
		}},
	}); err != nil {
		t.Fatal(err)
	}
	if err := collector.SendMetrics(ctx, []*pb.MetricFamily{
		{Name: names[0], Type: pb.MetricType_COUNTER, Node: nodes[1], Role: roles[1], Metric: []*pb.Metric{
			{
				Counter: &pb.Counter{Value: 21.0}, Collecttime: ts,
			},
			{
				Counter: &pb.Counter{Value: 66.0}, Collecttime: ts,
			},
		}},
	}); err != nil {
		t.Fatal(err)
	}
	valuesRe := regexp.MustCompile(`\([^)]*\),?\s?`) // find pattern like (1,2,3)
	nameRe := regexp.MustCompile(`\.(\w+)\svalues`)  // find table name
	nameAndValueCnt := func(s string) (name string, cnt int) {
		cnt = len(valuesRe.FindAllString(s, -1))
		matches := nameRe.FindStringSubmatch(s)
		if len(matches) > 1 {
			name = matches[1]
		} else {
			name = "<nil>"
		}
		return name, cnt
	}

	receiveSQL := func() string {
		t.Helper()
		select {
		case sql := <-sqlch:
			return sql
		case <-time.After(3 * time.Second):
			t.Fatal("collector did not publish the expected SQL batch")
			return ""
		}
	}

	// Observe threshold publication while live; shutdown drainage cannot satisfy it.
	name, cnt := nameAndValueCnt(receiveSQL())
	if name != names[0] || cnt != 3 {
		t.Fatalf("m1 metric should be flushed live with 3 rows, got %s with %d rows", name, cnt)
	}

	var stopped bool
	stopCh, stopped = collector.Stop(true)
	if !stopped {
		t.Fatal("collector was not running")
	}
	if !waitForStop() {
		t.Fatal("collector graceful stop did not finish")
	}
	// m2 remains below the threshold and is owned by graceful shutdown.
	name, cnt = nameAndValueCnt(receiveSQL())
	if name != names[1] || cnt != 2 {
		t.Errorf("m2 metric should be drained with 2 rows, got %s with %d rows", name, cnt)
	}
}

type dummyStringWriter struct {
	name string
	ch   chan string
	// csvWriter
	writer table.RowWriter
}

func (w *dummyStringWriter) WriteString(s string) (n int, err error) {
	n = len(s)
	w.ch <- w.name
	w.ch <- s
	return n, nil
}

func (w *dummyStringWriter) WriteRow(row *table.Row) error {
	return w.writer.WriteRow(row)
}

func (w *dummyStringWriter) FlushAndClose() (int, error) {
	return w.writer.FlushAndClose()
}

func (w *dummyStringWriter) GetContent() string { return "" }

func (w *dummyStringWriter) GetContentLength() int { return 0 }

func newDummyFSWriterFactory(csvCh chan string) table.WriterFactory {
	return table.NewWriterFactoryGetter(
		func(_ context.Context, account string, tbl *table.Table, ts time.Time) table.RowWriter {
			w := &dummyStringWriter{name: tbl.Table, ch: csvCh}
			w.writer = etl.NewCSVWriter(context.TODO(), w)
			return w
		},
		nil,
	)
}

func dummyInitView(ctx context.Context, tbls []string) {
	for _, tbl := range tbls {
		GetMetricViewWithLabels(ctx, tbl, []string{metricTypeColumn.Name, metricAccountColumn.Name})
	}
}

func TestFSCollector(t *testing.T) {
	ctx := context.Background()
	csvCh := make(chan string, 100)
	factory := newDummyFSWriterFactory(csvCh)
	collector := newMetricFSCollector(factory, WithFlushInterval(3*time.Second), WithMetricThreshold(4))
	collector.Start(context.TODO())
	defer collector.Stop(false)
	names := []string{"m1", "m2"}
	nodes := []string{"e669d136-24f3-11ed-ba8c-d6aee46d73fa", "e9b89520-24f3-11ed-ba8c-d6aee46d73fa"}
	roles := []string{"ping", "pong"}
	ts := time.Now().UnixMicro()
	dummyInitView(ctx, names)
	go func() {
		_ = collector.SendMetrics(context.TODO(), []*pb.MetricFamily{
			{Name: names[0], Type: pb.MetricType_COUNTER, Node: nodes[0], Role: roles[0], Metric: []*pb.Metric{
				{
					Label:   []*pb.LabelPair{{Name: "account", Value: "user"}},
					Counter: &pb.Counter{Value: 12.0}, Collecttime: ts,
				},
			}},
			{Name: names[1], Type: pb.MetricType_RAWHIST, Metric: []*pb.Metric{
				{
					Label:   []*pb.LabelPair{{Name: "type", Value: "select"}, {Name: "account", Value: "user"}},
					RawHist: &pb.RawHist{Samples: []*pb.Sample{{Datetime: ts, Value: 12.0}, {Datetime: ts, Value: 12.0}}},
				},
			}},
		})

		_ = collector.SendMetrics(context.TODO(), []*pb.MetricFamily{
			{Name: names[0], Type: pb.MetricType_COUNTER, Node: nodes[1], Role: roles[1], Metric: []*pb.Metric{
				{
					Label:   []*pb.LabelPair{{Name: "account", Value: "user"}},
					Counter: &pb.Counter{Value: 21.0}, Collecttime: ts,
				},
				{
					Label:   []*pb.LabelPair{{Name: "account", Value: "user"}},
					Counter: &pb.Counter{Value: 66.0}, Collecttime: ts,
				},
			}},
		})
	}()
	M1ValuesRe := regexp.MustCompile(`m1,(.*[,]?)+\n`) // find pattern like m1,...,...,...\n
	M2ValuesRe := regexp.MustCompile(`m2,(.*[,]?)+\n`) // find pattern like m2,...,...,...\n
	nameAndValueCnt := func(n, s string, re *regexp.Regexp) (name string, cnt int) {
		t.Logf("name: %s, csv: %s", n, s)
		cnt = len(re.FindAllString(s, -1))
		if cnt > 0 {
			name = n
		} else {
			name = "<nil>"
		}
		return name, cnt
	}

	n, s := <-csvCh, <-csvCh
	name, cnt := nameAndValueCnt(n, s, M1ValuesRe)
	if name != SingleMetricTable.GetName() || cnt != 3 {
		t.Errorf("m1 metric should be flushed first with 3 rows, got %s with %d rows", name, cnt)
	}

	name, cnt = nameAndValueCnt(n, s, M2ValuesRe)
	if name != SingleMetricTable.GetName() || cnt != 2 {
		t.Errorf("m2 metric should be flushed first with 2 rows, got %s with %d rows", name, cnt)
	}
}

type metricCollectorOutageFS struct {
	fileservice.FileService
	recovered    atomic.Bool
	failedKeys   sync.Map
	failures     chan string
	retryEntered chan string
	retryRelease <-chan struct{}
	retryOnce    sync.Once
	healthy      chan string
}

var errMetricCollectorOutage = errors.New("metric table upload unavailable")

func (fs *metricCollectorOutageFS) Write(ctx context.Context, vec fileservice.IOVector) error {
	if path.Base(path.Dir(vec.FilePath)) == SingleMetricTable.GetName() && !fs.recovered.Load() {
		if _, seen := fs.failedKeys.LoadOrStore(vec.FilePath, struct{}{}); !seen {
			fs.failures <- vec.FilePath
		} else if fs.retryEntered != nil {
			// Decide this attempt fails before the shutdown test can recover storage.
			fs.retryOnce.Do(func() {
				fs.retryEntered <- vec.FilePath
				<-fs.retryRelease
			})
		}
		return errMetricCollectorOutage
	}
	err := fs.FileService.Write(ctx, vec)
	if err == nil && path.Base(path.Dir(vec.FilePath)) == SqlStatementCUTable.GetName() {
		fs.healthy <- vec.FilePath
	}
	return err
}

func TestFSCollectorIsolatesSaturatedMetricUploads(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	// This test exercises collector backpressure, not local disk durability.
	base, err := fileservice.NewMemoryFS("etl", fileservice.DisabledCacheConfig, nil)
	require.NoError(t, err)
	t.Cleanup(func() { base.Close(context.Background()) })
	const pendingLimit = 16
	const waitTimeout = 30 * time.Second
	fs := &metricCollectorOutageFS{
		FileService: base,
		failures:    make(chan string, pendingLimit+1),
		healthy:     make(chan string, 1),
	}
	factory := export.GetWriterFactory(fs, "node", "CN", false)
	collector := newMetricFSCollector(factory, WithSqlWorkerNum(1), WithMetricThreshold(1), WithFlushInterval(time.Hour))
	ts := time.Now()
	row := SingleMetricTable.GetRow(ctx)
	defer row.Free()
	row.Reset()
	for range pendingLimit {
		writer := factory.GetRowWriter(ctx, row.GetAccount(), SingleMetricTable, ts)
		require.NoError(t, writer.WriteRow(row))
		_, err := table.NewRowRequest(writer, nil).Handle()
		require.ErrorIs(t, err, errMetricCollectorOutage)
		<-fs.failures
	}

	require.True(t, collector.Start(ctx))
	var stop <-chan struct{}
	t.Cleanup(func() {
		if stop == nil {
			stop, _ = collector.Stop(false)
		}
		select {
		case <-stop:
		case <-time.After(waitTimeout):
			t.Error("collector did not stop")
		}
	})
	require.False(t, collector.Start(ctx))

	samples := func(name string, values ...float64) *pb.MetricFamily {
		mf := &pb.MetricFamily{Name: name, Node: "node", Role: "CN", Type: pb.MetricType_COUNTER}
		for _, value := range values {
			mf.Metric = append(mf.Metric, &pb.Metric{Counter: &pb.Counter{Value: value}, Collecttime: ts.UnixMicro()})
		}
		return mf
	}
	require.NoError(t, collector.SendMetrics(ctx, []*pb.MetricFamily{samples("ordinary", 21, 22)}))
	var blockedPath string
	select {
	case blockedPath = <-fs.failures:
	case <-time.After(waitTimeout):
		t.Fatal("ordinary metric did not reach the saturated publisher")
	}

	// Keep the publisher blocked while overflowing the upstream queues. A healthy
	// table in the same call must still be admitted and written.
	burst := make([]*pb.MetricFamily, 0, 513)
	for range 512 {
		burst = append(burst, samples("ordinary", 23, 24))
	}
	burst = append(burst, samples(SqlStatementCUTable.GetName(), 42, 43))
	sendErr := collector.SendMetrics(ctx, burst)
	require.ErrorContains(t, sendErr, "collector item queue is full")
	requireCUFile := func(value string) {
		t.Helper()
		select {
		case file := <-fs.healthy:
			vec := fileservice.IOVector{FilePath: file, Entries: []fileservice.IOEntry{{Size: -1}}}
			require.NoError(t, base.Read(ctx, &vec))
			defer vec.Release()
			require.Contains(t, string(vec.Entries[0].Data), ","+value+",node,CN,")
		case <-time.After(waitTimeout):
			t.Fatal("healthy CU upload blocked behind the saturated metric publisher")
		}
	}
	requireCUFile("42")

	// The second healthy batch is below the flush threshold and must drain on Stop.
	require.NoError(t, collector.SendMetrics(ctx, []*pb.MetricFamily{samples(SqlStatementCUTable.GetName(), 44)}))
	var stopped bool
	stop, stopped = collector.Stop(true)
	require.True(t, stopped)
	requireCUFile("44")
	_, err = base.StatFile(ctx, blockedPath)
	require.Error(t, err, "ordinary upload must still be blocked when the CU file is persisted")

	fs.recovered.Store(true)
	select {
	case <-stop:
	case <-time.After(waitTimeout):
		t.Fatal("collector did not drain after storage recovered")
	}
	_, err = base.StatFile(ctx, blockedPath)
	require.NoError(t, err, "active upload must retain its original key until recovery")
}

func TestFSCollectorDrainsPendingUploadWithoutAnotherWrite(t *testing.T) {
	testFSCollectorRetriesPendingUpload(t, true)
}

func TestFSCollectorRetriesPendingUploadWhileRunning(t *testing.T) {
	testFSCollectorRetriesPendingUpload(t, false)
}

func testFSCollectorRetriesPendingUpload(t *testing.T, shutdown bool) {
	t.Helper()
	ctx := t.Context()
	// Leave room for the collector's 10s drain-idle watchdog to report a stalled
	// upload; this is an outer hang guard, not a 3s latency requirement.
	const waitTimeout = 30 * time.Second
	const cleanupTimeout = 5 * time.Second
	// Retry/drain semantics, not LocalETLFS disk durability, are under test here.
	// Use memory FS so the timeout measures collector progress, not disk latency.
	base, err := fileservice.NewMemoryFS("etl", fileservice.DisabledCacheConfig, nil)
	require.NoError(t, err)
	t.Cleanup(func() { base.Close(context.Background()) })
	var retryEntered chan string
	var retryRelease chan struct{}
	if shutdown {
		retryEntered = make(chan string, 1)
		retryRelease = make(chan struct{})
	}
	var retryReleaseOnce sync.Once
	releaseRetry := func() {
		if retryRelease != nil {
			retryReleaseOnce.Do(func() { close(retryRelease) })
		}
	}
	fs := &metricCollectorOutageFS{
		FileService:  base,
		failures:     make(chan string, 1),
		retryEntered: retryEntered,
		retryRelease: retryRelease,
	}
	factory := export.GetWriterFactory(fs, "node", "CN", false)
	collector := newMetricFSCollector(factory, WithSqlWorkerNum(1), WithMetricThreshold(1), WithFlushInterval(time.Hour))
	require.True(t, collector.Start(ctx))
	var stopDone <-chan struct{}
	t.Cleanup(func() {
		releaseRetry()
		if stopDone == nil {
			stopDone, _ = collector.Stop(false)
		}
		if stopDone != nil {
			select {
			case <-stopDone:
			case <-time.After(cleanupTimeout):
				t.Error("collector did not stop during cleanup")
			}
		}
	})
	now := time.Now().UnixMicro()
	require.NoError(t, collector.SendMetrics(ctx, []*pb.MetricFamily{{
		Name: "test_metric", Node: "node", Role: "CN", Type: pb.MetricType_COUNTER,
		Metric: []*pb.Metric{
			{Counter: &pb.Counter{Value: 31}, Collecttime: now},
			{Counter: &pb.Counter{Value: 32}, Collecttime: now},
		},
	}}))

	var failedPath string
	select {
	case failedPath = <-fs.failures:
	case <-time.After(waitTimeout):
		t.Fatal("collector did not attempt the metric upload")
	}
	_, err = base.StatFile(ctx, failedPath)
	require.Error(t, err)

	// No more batches arrive. For shutdown, hold the first background retry after
	// it commits to failure so Stop must drain the requeued upload after recovery.
	if shutdown {
		select {
		case retryPath := <-retryEntered:
			require.Equal(t, failedPath, retryPath)
		case <-time.After(waitTimeout):
			t.Fatal("collector did not start a retry of the pending upload")
		}
		done, stopped := collector.Stop(true)
		stopDone = done
		require.True(t, stopped)
		fs.recovered.Store(true)
		releaseRetry()
		select {
		case <-done:
		case <-time.After(waitTimeout):
			t.Fatal("collector did not drain pending uploads")
		}
	} else {
		// Verify retry without new batches while the collector remains live.
		fs.recovered.Store(true)
		require.Eventually(t, func() bool {
			_, err := base.StatFile(ctx, failedPath)
			return err == nil
		}, waitTimeout, 10*time.Millisecond, "collector must retry without new batches or shutdown")
	}
	vec := fileservice.IOVector{FilePath: failedPath, Entries: []fileservice.IOEntry{{Size: -1}}}
	require.NoError(t, base.Read(ctx, &vec))
	defer vec.Release()
	data := string(vec.Entries[0].Data)
	require.Contains(t, data, ",31,node,CN,")
	require.Contains(t, data, ",32,node,CN,")
}

type metricCollectorBlockedWrites struct {
	fileservice.FileService
	attempts atomic.Int32
	started  chan metricCollectorWriteEvent
	written  chan string
	errors   chan metricCollectorWriteEvent
	release  chan struct{}
}

type metricCollectorWriteEvent struct {
	path    string
	attempt int32
	err     error
}

func (fs *metricCollectorBlockedWrites) Write(ctx context.Context, vec fileservice.IOVector) error {
	attempt := fs.attempts.Add(1)
	path := vec.FilePath
	if attempt <= 3 {
		// The first three starts are the admission proof. Do not send retries
		// here, because a failed backend may retry without a test receiver.
		fs.started <- metricCollectorWriteEvent{path: path, attempt: attempt}
	}
	if attempt <= 2 {
		<-fs.release // Simulate a backend holding an upload despite cancellation.
	}
	err := fs.FileService.Write(context.WithoutCancel(ctx), vec)
	if err != nil {
		select {
		case fs.errors <- metricCollectorWriteEvent{path: path, attempt: attempt, err: err}:
		default:
		}
		return err
	}
	fs.written <- path
	return err
}

func TestFSCollectorUsesRemainingFirstUploadSlot(t *testing.T) {
	ctx := t.Context()
	// This test exercises upload admission and drain ordering, not local disk
	// durability. Keep storage in memory so the deadline measures collector
	// progress instead of filesystem scheduling under coverage or race.
	const waitTimeout = 30 * time.Second
	const cleanupTimeout = 5 * time.Second
	base, err := fileservice.NewMemoryFS("etl", fileservice.DisabledCacheConfig, nil)
	require.NoError(t, err)
	defer base.Close(context.Background())
	fs := &metricCollectorBlockedWrites{
		FileService: base,
		started:     make(chan metricCollectorWriteEvent, 3),
		written:     make(chan string, 3),
		errors:      make(chan metricCollectorWriteEvent, 1),
		release:     make(chan struct{}),
	}
	release := sync.OnceFunc(func() { close(fs.release) })
	factory := export.GetWriterFactory(fs, "node", "CN", false)
	collector := newMetricFSCollector(factory, WithSqlWorkerNum(1), WithMetricThreshold(1), WithFlushInterval(time.Hour))
	require.True(t, collector.Start(ctx))
	var done <-chan struct{}
	defer func() {
		release()
		if done == nil {
			done, _ = collector.Stop(true)
		}
		select {
		case <-done:
		case <-time.After(cleanupTimeout):
			t.Error("collector did not finish after releasing the blocked uploads")
		}
	}()

	ts := time.Now().UnixMicro()
	send := func(name string) {
		t.Helper()
		require.NoError(t, collector.SendMetrics(ctx, []*pb.MetricFamily{{
			Name: name, Node: "node", Role: "CN", Type: pb.MetricType_COUNTER,
			Metric: []*pb.Metric{
				{Counter: &pb.Counter{Value: 21}, Collecttime: ts},
				{Counter: &pb.Counter{Value: 22}, Collecttime: ts},
			},
		}}))
	}
	waitForStart := func(phase string) metricCollectorWriteEvent {
		t.Helper()
		select {
		case event := <-fs.started:
			return event
		case event := <-fs.errors:
			t.Fatalf("upload %q failed during %s on attempt %d: %v", event.path, phase, event.attempt, event.err)
			return metricCollectorWriteEvent{}
		case <-time.After(waitTimeout):
			t.Fatalf("upload did not reach %s within %s after %d attempts", phase, waitTimeout, fs.attempts.Load())
			return metricCollectorWriteEvent{}
		}
	}
	checkFile := func(file, name string) {
		t.Helper()
		vec := fileservice.IOVector{FilePath: file, Entries: []fileservice.IOEntry{{Size: -1}}}
		require.NoError(t, base.Read(ctx, &vec))
		defer vec.Release()
		data := string(vec.Entries[0].Data)
		require.Equal(t, 2, strings.Count(data, name+","))
		require.Contains(t, data, ",21,node,CN,")
		require.Contains(t, data, ",22,node,CN,")
	}

	send("blocked_one")
	firstStart := waitForStart("the first blocked storage write")
	send("blocked_two")
	secondStart := waitForStart("the second blocked storage write")
	send("healthy")
	thirdStart := waitForStart("the healthy storage write")
	third := func() string {
		t.Helper()
		select {
		case file := <-fs.written:
			return file
		case event := <-fs.errors:
			t.Fatalf("upload %q failed after %s started on attempt %d: %v", event.path, "the healthy storage write", event.attempt, event.err)
			return ""
		case <-time.After(waitTimeout):
			t.Fatalf("healthy storage write did not complete within %s after %d attempts", waitTimeout, fs.attempts.Load())
			return ""
		}
	}()
	require.Equal(t, int32(1), firstStart.attempt)
	require.Equal(t, int32(2), secondStart.attempt)
	require.Equal(t, int32(3), thirdStart.attempt)
	require.Equal(t, thirdStart.path, third, "healthy upload must complete the third admitted write")
	first, second := firstStart.path, secondStart.path
	checkFile(third, "healthy")
	for _, file := range []string{first, second} {
		_, err := base.StatFile(ctx, file)
		require.Error(t, err)
	}
	release()
	var stopped bool
	done, stopped = collector.Stop(true)
	require.True(t, stopped)
	select {
	case <-done:
	case <-time.After(waitTimeout):
		t.Fatal("graceful shutdown did not wait for accepted uploads")
	}
	select {
	case event := <-fs.errors:
		t.Fatalf("upload %q failed during graceful drain on attempt %d: %v", event.path, event.attempt, event.err)
	default:
	}
	checkFile(first, "blocked_one")
	checkFile(second, "blocked_two")
}

type metricCollectorSlowWrites struct {
	fileservice.FileService
	started chan string
	written chan string
	stalled bool
}

func (fs *metricCollectorSlowWrites) Write(ctx context.Context, vec fileservice.IOVector) error {
	fs.started <- vec.FilePath
	if fs.stalled {
		<-ctx.Done()
		return ctx.Err()
	}
	timer := time.NewTimer(4 * time.Second)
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

func TestFSCollectorGracefullyDrainsSlowUploads(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const batches = 12
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		base, err := fileservice.NewMemoryFS("etl", fileservice.DisabledCacheConfig, nil)
		require.NoError(t, err)
		fs := &metricCollectorSlowWrites{
			FileService: base,
			started:     make(chan string, batches),
			written:     make(chan string, batches),
		}
		factory := export.GetWriterFactory(fs, "node", "CN", false)
		collector := newMetricFSCollector(factory, WithSqlWorkerNum(1), WithMetricThreshold(1), WithFlushInterval(time.Hour))
		require.True(t, collector.Start(ctx))
		want := make(map[string][]float64, batches)
		ts := time.Now().UnixMicro()
		for i := range batches {
			name := fmt.Sprintf("slow_metric_%02d", i)
			want[name] = []float64{float64(2*i + 1), float64(2*i + 2)}
			require.NoError(t, collector.SendMetrics(ctx, []*pb.MetricFamily{{
				Name: name, Node: "node", Role: "CN", Type: pb.MetricType_COUNTER,
				Metric: []*pb.Metric{
					{Counter: &pb.Counter{Value: float64(2*i + 1)}, Collecttime: ts},
					{Counter: &pb.Counter{Value: float64(2*i + 2)}, Collecttime: ts},
				},
			}}))
		}
		synctest.Wait()
		require.Len(t, fs.started, 3, "all first-upload slots should be active at shutdown")
		done, stopped := collector.Stop(true)
		require.True(t, stopped)
		select {
		case <-done:
		case <-time.After(25 * time.Second):
			t.Fatal("collector did not stop after the slow writes")
		}
		require.Len(t, fs.written, batches)
		synctest.Wait()
		for range batches {
			vec := fileservice.IOVector{FilePath: <-fs.written, Entries: []fileservice.IOEntry{{Size: -1}}}
			require.NoError(t, base.Read(ctx, &vec))
			wire := string(vec.Entries[0].Data)
			vec.Release()
			const headerSize = 16 + 8 // publisher UUID and sequence
			require.Greater(t, len(wire), headerSize)
			rows, err := csv.NewReader(strings.NewReader(wire[headerSize:])).ReadAll()
			require.NoError(t, err)
			require.Len(t, rows, 2)
			name := rows[0][0]
			values, ok := want[name]
			require.True(t, ok, "unexpected or duplicated batch: %s", name)
			for i, row := range rows {
				require.Len(t, row, 8)
				require.Equal(t, name, row[0])
				require.Equal(t, localTimeStr(ts), row[1])
				value, err := strconv.ParseFloat(row[2], 64)
				require.NoError(t, err)
				require.Equal(t, values[i], value, "sample value in batch %s", name)
				require.Equal(t, []string{"node", "CN"}, row[3:5])
			}
			delete(want, name)
		}
		require.Empty(t, want)
	})
}

func TestFSCollectorStopsWhenUploadsMakeNoProgress(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		base, err := fileservice.NewMemoryFS("etl", fileservice.DisabledCacheConfig, nil)
		require.NoError(t, err)
		const batches = 12
		fs := &metricCollectorSlowWrites{
			FileService: base,
			started:     make(chan string, batches),
			written:     make(chan string, batches),
			stalled:     true,
		}
		factory := export.GetWriterFactory(fs, "node", "CN", false)
		collector := newMetricFSCollector(factory, WithSqlWorkerNum(1), WithMetricThreshold(1), WithFlushInterval(time.Hour))
		require.True(t, collector.Start(ctx))
		mf := &pb.MetricFamily{
			Name: "stalled_metric", Node: "node", Role: "CN", Type: pb.MetricType_COUNTER,
			Metric: []*pb.Metric{
				{Counter: &pb.Counter{Value: 21}, Collecttime: time.Now().UnixMicro()},
				{Counter: &pb.Counter{Value: 22}, Collecttime: time.Now().UnixMicro()},
			},
		}
		for range batches {
			require.NoError(t, collector.SendMetrics(ctx, []*pb.MetricFamily{mf}))
		}
		synctest.Wait()
		require.Len(t, fs.started, 3)
		done, stopped := collector.Stop(true)
		require.True(t, stopped)
		select {
		case <-done:
		case <-time.After(15 * time.Second):
			t.Fatal("stalled uploads kept the collector from stopping")
		}
		synctest.Wait()
		require.Empty(t, fs.written)
	})
}

func TestFSCollectorShutdownWithSQLWriter(t *testing.T) {
	for _, inFlight := range []bool{true, false} {
		name := "queued"
		if inFlight {
			name = "in_flight"
		}
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				ctx, cancel := context.WithCancel(t.Context())
				defer cancel()
				dbholder.SetDBConn(nil)
				dbholder.SetSQLWriterDBUser("metric-shutdown-test", "")
				defer dbholder.SetSQLWriterDBAddressFunc(dbholder.GetSQLWriterDBAddressFunc())
				sqlStarted := make(chan struct{}, 2)
				dbholder.SetSQLWriterDBAddressFunc(func(sqlCtx context.Context, _ bool) (string, error) {
					sqlStarted <- struct{}{}
					<-sqlCtx.Done()
					// Connection setup returns its timeout after shutdown
					// has canceled the original collector context.
					time.Sleep(time.Second)
					return "", sqlCtx.Err()
				})

				base, err := fileservice.NewMemoryFS("etl", fileservice.DisabledCacheConfig, nil)
				require.NoError(t, err)
				fs := &metricCollectorSlowWrites{
					FileService: base,
					started:     make(chan string, 1),
					written:     make(chan string, 1),
				}
				threshold := 100
				if inFlight {
					threshold = 1
				}
				factory := export.GetWriterFactory(fs, "node", "CN", true)
				collector := newMetricFSCollector(factory, WithSqlWorkerNum(1),
					WithMetricThreshold(threshold), WithFlushInterval(time.Hour))
				require.True(t, collector.Start(ctx))
				ts := time.Now().UnixMicro()
				require.NoError(t, collector.SendMetrics(ctx, []*pb.MetricFamily{{
					Name: "shutdown_metric", Node: "node", Role: "CN", Type: pb.MetricType_COUNTER,
					Metric: []*pb.Metric{
						{Counter: &pb.Counter{Value: 3}, Collecttime: ts},
						{Counter: &pb.Counter{Value: 7}, Collecttime: ts},
					},
				}}))
				synctest.Wait()
				if inFlight {
					require.Len(t, sqlStarted, 1)
				}
				done, stopped := collector.Stop(true)
				require.True(t, stopped)
				select {
				case <-done:
				case <-time.After(25 * time.Second):
					t.Fatal("collector did not finish its shutdown handoff")
				}
				synctest.Wait()
				require.Len(t, fs.written, 1, "shutdown must keep the original accepted batch")
				if !inFlight {
					require.Empty(t, sqlStarted, "shutdown must skip SQL for a queued batch")
				}

				file := <-fs.written
				vec := fileservice.IOVector{FilePath: file, Entries: []fileservice.IOEntry{{Size: -1}}}
				require.NoError(t, base.Read(ctx, &vec))
				defer vec.Release()
				wire := vec.Entries[0].Data
				const headerSize = 16 + 8
				require.Greater(t, len(wire), headerSize)
				wantCSV := fmt.Sprintf("shutdown_metric,%s,3,node,CN,sys,0,\nshutdown_metric,%s,7,node,CN,sys,0,\n",
					localTimeStr(ts), localTimeStr(ts))
				require.Equal(t, wantCSV, string(wire[headerSize:]))
				assertShutdownMetricReplay(t, ctx, base, file, wire)
			})
		})
	}
}

type saturatedMetricUploads struct {
	fileservice.FileService
	started atomic.Int32
	written chan string
}

func (fs *saturatedMetricUploads) Write(ctx context.Context, vec fileservice.IOVector) error {
	delay := 6 * time.Second
	if fs.started.Add(1) <= 3 {
		delay = 5 * time.Second
	}
	select {
	case <-time.After(delay):
	case <-ctx.Done():
		return ctx.Err()
	}
	if err := fs.FileService.Write(ctx, vec); err != nil {
		return err
	}
	fs.written <- vec.FilePath
	return nil
}

func TestFSCollectorShutdownWithSaturatedSQLFallbackUploads(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		dbholder.SetDBConn(nil)
		dbholder.SetSQLWriterDBUser("metric-shutdown-test", "")
		defer dbholder.SetSQLWriterDBAddressFunc(dbholder.GetSQLWriterDBAddressFunc())
		var attempts atomic.Int32
		releaseSQL := make(chan struct{})
		release := sync.OnceFunc(func() { close(releaseSQL) })
		defer release()
		dbholder.SetSQLWriterDBAddressFunc(func(ctx context.Context, _ bool) (string, error) {
			if attempts.Add(1) > 3 {
				select {
				case <-releaseSQL:
				case <-ctx.Done():
				}
			}
			return "", errors.New("SQL outcome unavailable")
		})
		base, err := fileservice.NewMemoryFS("etl", fileservice.DisabledCacheConfig, nil)
		require.NoError(t, err)
		const batches = 5
		fs := &saturatedMetricUploads{FileService: base, written: make(chan string, batches)}
		collector := newMetricFSCollector(export.GetWriterFactory(fs, "node", "CN", true),
			WithSqlWorkerNum(2), WithMetricThreshold(1), WithFlushInterval(time.Hour))
		require.True(t, collector.Start(ctx))
		ts := time.Now().UnixMicro()
		wantCSV := make(map[string]string, batches)
		for i := range batches {
			name := fmt.Sprintf("shutdown_saturated_%d", i)
			a, b := 2*i+1, 2*i+2
			wantCSV[name] = fmt.Sprintf("%s,%s,%d,node,CN,sys,0,\n%s,%s,%d,node,CN,sys,0,\n",
				name, localTimeStr(ts), a, name, localTimeStr(ts), b)
			require.NoError(t, collector.SendMetrics(ctx, []*pb.MetricFamily{{
				Name: name, Node: "node", Role: "CN", Type: pb.MetricType_COUNTER,
				Metric: []*pb.Metric{
					{Counter: &pb.Counter{Value: float64(a)}, Collecttime: ts},
					{Counter: &pb.Counter{Value: float64(b)}, Collecttime: ts},
				},
			}}))
			synctest.Wait()
		}
		require.EqualValues(t, 4, attempts.Load(), "one SQL batch should still own the origin slot")
		require.EqualValues(t, 3, fs.started.Load(), "all normal upload slots should be occupied")
		start := time.Now()
		done, stopped := collector.Stop(true)
		require.True(t, stopped)
		release()
		select {
		case <-done:
		case <-time.After(20 * time.Second):
			t.Fatal("collector did not finish draining its uploads")
		}
		synctest.Wait()
		require.Len(t, fs.written, batches, "shutdown must persist every accepted SQL fallback")
		require.Equal(t, 11*time.Second, time.Since(start), "the last upload starts at five seconds and writes for six")

		type storedBatch struct {
			path string
			wire []byte
			seq  uint64
		}
		stored := make([]storedBatch, 0, batches)
		for range batches {
			file := <-fs.written
			vec := fileservice.IOVector{FilePath: file, Entries: []fileservice.IOEntry{{Size: -1}}}
			require.NoError(t, base.Read(ctx, &vec))
			wire := slices.Clone(vec.Entries[0].Data)
			vec.Release()
			require.Greater(t, len(wire), 24)
			csv := string(wire[24:])
			name, _, _ := strings.Cut(csv, ",")
			require.Contains(t, wantCSV, name)
			require.Equal(t, wantCSV[name], csv)
			delete(wantCSV, name)
			stored = append(stored, storedBatch{file, wire, binary.BigEndian.Uint64(wire[16:24])})
		}
		require.Empty(t, wantCSV)
		slices.SortFunc(stored, func(a, b storedBatch) int { return cmp.Compare(a.seq, b.seq) })
		for i, batch := range stored {
			require.EqualValues(t, i+1, batch.seq)
			// Keep only the selected file visible to the merger for each replay.
			replayFS, err := fileservice.NewMemoryFS("etl", fileservice.DisabledCacheConfig, nil)
			require.NoError(t, err)
			require.NoError(t, replayFS.Write(ctx, fileservice.IOVector{
				FilePath: batch.path, Entries: []fileservice.IOEntry{{Size: int64(len(batch.wire)), Data: batch.wire}},
			}))
			assertShutdownMetricReplay(t, ctx, replayFS, batch.path, batch.wire)
		}
	})
}

func assertShutdownMetricReplay(t *testing.T, ctx context.Context, fs fileservice.FileService, file string, wire []byte) {
	t.Helper()
	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	dbholder.SetDBConn(db)
	defer func() {
		dbholder.SetDBConn(nil)
		_ = db.Close()
	}()
	id, ok := table.MetricBatchID(file)
	require.True(t, ok)
	publisher, err := uuid.FromBytes(wire[:16])
	require.NoError(t, err)
	seq := int(binary.BigEndian.Uint64(wire[16:24]))
	require.Positive(t, seq)
	merge, err := export.NewMerge(ctx, "", export.WithFileService(fs), export.WithTable(SingleMetricTable))
	require.NoError(t, err)
	defer merge.Stop()
	for attempt := range 2 {
		if attempt > 0 {
			require.NoError(t, fs.Write(ctx, fileservice.IOVector{
				FilePath: file, Entries: []fileservice.IOEntry{{Size: int64(len(wire)), Data: wire}},
			}))
		}
		mock.ExpectExec("^START TRANSACTION$").WillReturnResult(sqlmock.NewResult(0, 0))
		mock.ExpectExec("^insert into system_metrics.metric_file_progress").WithArgs(publisher.String(), 0).
			WillReturnResult(sqlmock.NewResult(0, 1))
		mock.ExpectQuery("^select first_seq, last_seq from system_metrics.metric_file_progress").WithArgs(publisher.String(), seq).
			WillReturnRows(sqlmock.NewRows([]string{"first_seq", "last_seq"}).AddRow(0, seq-1+attempt))
		if attempt == 0 {
			mock.ExpectExec("^insert into system_metrics.metric_batch_receipt").WithArgs(id.String(), id.String()).
				WillReturnResult(sqlmock.NewResult(0, 1))
			mock.ExpectQuery("^SELECT @@session.max_allowed_packet, @@session.sql_mode").
				WillReturnRows(sqlmock.NewRows([]string{"limit", "mode"}).AddRow(1<<20, ""))
			query := "LOAD DATA INLINE FORMAT='csv', DATA='" + string(wire[24:]) + "' INTO TABLE " + SingleMetricTable.GetIdentify() + " FIELDS TERMINATED BY ','"
			mock.ExpectExec(regexp.QuoteMeta(query)).WillReturnResult(sqlmock.NewResult(0, 2))
			mock.ExpectQuery("^select last_seq from system_metrics.metric_file_progress").WithArgs(publisher.String(), seq+1).
				WillReturnRows(sqlmock.NewRows([]string{"last_seq"}))
			mock.ExpectExec("^update system_metrics.metric_file_progress").WithArgs(seq, publisher.String(), 0).
				WillReturnResult(sqlmock.NewResult(0, 1))
		}
		mock.ExpectExec("^COMMIT$").WillReturnResult(sqlmock.NewResult(0, 0))
		mock.ExpectExec("^START TRANSACTION$").WillReturnResult(sqlmock.NewResult(0, 0))
		mock.ExpectExec("^insert into system_metrics.metric_file_progress").WithArgs(publisher.String(), -1).
			WillReturnResult(sqlmock.NewResult(0, 1))
		mock.ExpectExec("^delete from system_metrics.metric_batch_receipt").WithArgs(id.String()).
			WillReturnResult(sqlmock.NewResult(0, 1))
		mock.ExpectExec("^COMMIT$").WillReturnResult(sqlmock.NewResult(0, 0))
		require.NoError(t, merge.Main(ctx))
		_, err = fs.StatFile(ctx, file)
		require.True(t, moerr.IsMoErrCode(err, moerr.ErrFileNotFound))
		require.NoError(t, mock.ExpectationsWereMet())
	}
}
