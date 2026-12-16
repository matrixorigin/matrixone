// Copyright 2026 Matrix Origin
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

package external

import (
	"bytes"
	"context"
	"io"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/fileservice"
	"github.com/matrixorigin/matrixone/pkg/logutil"
	pbplan "github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/crt"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	"github.com/matrixorigin/matrixone/pkg/sql/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/util/csvparser"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
)

const localCSVChunkLimit = 1 << 20

var errLocalCSVCaptureFull = moerr.NewInternalErrorNoCtx("LOCAL CSV capture needs serial replay")

// Resolve once in Open; SET cannot change an active reader's policy.
func localCSVWorkers(p *ExternalParam, proc *process.Process) int {
	resolve := proc.GetResolveVariableFunc()
	if resolve == nil {
		return 0
	}
	value, err := resolve("local_csv_workers", true, false)
	if err != nil {
		return 0
	}
	configured, ok := value.(int64)
	if !ok || configured < 2 || configured > 16 {
		return 0
	}
	if p.Extern == nil || p.Extern.Format != tree.CSV ||
		p.Extern.ExternType != int32(pbplan.ExternType_LOAD) || p.Extern.Tail == nil ||
		p.Extern.Tail.IgnoredLines != 0 || p.ErrorMode.Tolerate || p.ErrorMode.WantLine ||
		p.ParallelLoad || p.ClusterTable != nil || p.ForeignScan != nil || p.KafkaScan != nil ||
		p.Extern.ScanType == tree.INLINE || len(p.Attrs) == 0 || len(p.Attrs) > 64 || p.maxBatchSize < localCSVChunkLimit ||
		!singleCSVStream(p) ||
		plan.GetCSVComment(p.Extern) != "" {
		return 0
	}
	if p.Extern.Tail.Lines != nil && p.Extern.Tail.Lines.StartingBy != "" {
		return 0
	}
	for i, a := range p.Attrs {
		if int(a.ColIndex) != i || int(a.ColFieldIndex) != i || i >= len(p.Cols) || p.Cols[i] == nil || strings.HasPrefix(a.ColName, "__mo_") {
			return 0
		}
		// typeswitch:partial deliberately narrow parallel CSV admission; other types retain serial conversion.
		switch types.T(p.Cols[i].Typ.Id) {
		case types.T_bool, types.T_int8, types.T_int16, types.T_int32, types.T_int64,
			types.T_uint8, types.T_uint16, types.T_uint32, types.T_uint64,
			types.T_float32, types.T_float64, types.T_decimal64, types.T_decimal128,
			types.T_date, types.T_datetime, types.T_timestamp, types.T_char, types.T_varchar:
		default:
			return 0
		}
	}
	workers := min(int(configured), runtime.GOMAXPROCS(0))
	// A single stream has one source owner; respect the same session max_dop used
	// by the compiler for other execution fanouts.
	if value, err := resolve("max_dop", true, false); err == nil {
		if maxDop, ok := value.(int64); ok && maxDop > 0 && maxDop < int64(workers) {
			workers = int(maxDop)
		}
	}
	return workers
}

func singleCSVStream(p *ExternalParam) bool {
	switch crt.GetCompressType(p.Extern.CompressType, p.Fileparam.Filepath) {
	case tree.NOCOMPRESS:
		return p.Extern.Local
	case tree.GZIP, tree.GZ, tree.ZSTD:
		if p.Extern.Local {
			return true
		}
		// A fanout shard can itself contain exactly one whole file. Check
		// the original pattern as well as the selected file and range.
		if p.Extern.ScanType != tree.INFILE || plan.LoadMayListFiles(p.Extern) ||
			len(p.FileList) != 1 || p.Idx != 0 || p.Extern.FileStartOff != 0 ||
			len(p.FileOffset) != 2 || p.FileOffset[0] != 0 || p.FileOffset[1] != -1 {
			return false
		}
		// Unqualified disk paths use LocalETLFS and an owned, once-closed
		// file. Other services need their own read interruption contract.
		path, err := fileservice.ParsePath(p.Fileparam.Filepath)
		return err == nil && path.Service == ""
	default:
		return false
	}
}

// Captures ALL read-ahead since the last published chunk, including a partial
// record. Exhaustion is a handoff request, never a SQL record-size error.
type localCSVCapture struct {
	r         io.Reader
	buf       []byte
	base      int64
	limit     int
	sourceErr error
}

func (c *localCSVCapture) Read(p []byte) (int, error) {
	remaining := c.limit - len(c.buf)
	if remaining <= 0 {
		return 0, errLocalCSVCaptureFull
	}
	if len(p) > remaining {
		p = p[:remaining]
	}
	n, err := c.r.Read(p)
	c.buf = append(c.buf, p[:n]...)
	if err != nil && err != io.EOF {
		c.sourceErr = err
	}
	return n, err
}

type localCSVFramer struct {
	capture      *localCSVCapture
	parser       *csvparser.CSVParser
	target, rows int
}

func newLocalCSVFramer(extern *tree.ExternParam, r io.Reader, target, limit, rows int) (*localCSVFramer, error) {
	c := &localCSVCapture{r: r, limit: limit, buf: make([]byte, 0, limit)}
	p, err := newCSVLoadParser(extern, c)
	if err != nil {
		return nil, err
	}
	return &localCSVFramer{capture: c, parser: p, target: target, rows: rows}, nil
}
func (f *localCSVFramer) next(dst []byte) (raw []byte, start int64, rows int, eof bool, err error) {
	c := f.capture
	start = c.base
	for rows < f.rows {
		err = f.parser.ScanRecordBoundary()
		if err == io.EOF {
			eof = true
			err = nil
			break
		}
		if err != nil {
			return nil, start, rows, false, err
		}
		rows++
		if f.parser.Pos()-start >= int64(f.target) {
			break
		}
	}
	used := int(f.parser.Pos() - start)
	if used < 0 || used > len(c.buf) {
		return nil, start, rows, false, moerr.NewInternalErrorNoCtx("invalid LOCAL CSV boundary")
	}
	// Caller owns a fixed-capacity slot; never retain a growable raw queue.
	if cap(dst) < used {
		return nil, start, rows, false, errLocalCSVCaptureFull
	}
	raw = dst[:used]
	copy(raw, c.buf[:used])
	copy(c.buf, c.buf[used:])
	c.buf = c.buf[:len(c.buf)-used]
	c.base += int64(used)
	return
}

type localCSVSlot struct {
	free    chan struct{}
	done    chan struct{}
	raw     []byte
	offset  int64
	bat     *batch.Batch
	eof     bool
	err     error
	replay  []byte
	handoff bool
}

// Slot ownership moves producer -> worker -> ordered consumer -> producer.
// The returned batch owns the swapped vectors until the caller's next read.
type localCSVParallel struct {
	workers           int
	source            io.ReadCloser
	interrupt         func() // only the raw input, never the decoder
	param             *ExternalParam
	proc              *process.Process
	ctx               context.Context
	cancel            context.CancelFunc
	stopClose         func()
	normalEOF         atomic.Bool
	abortOnce         sync.Once
	slots             []*localCSVSlot
	jobs              chan *localCSVSlot
	wg                sync.WaitGroup
	next              int
	reservation       *process.ExecutionTransientMemoryReservation
	replayReservation *process.ExecutionTransientMemoryReservation
	serial            *CsvReader
}

// Capture the input for this Open. Closing a decoder while its Read is
// blocked races with codec state. Only the raw input may be interrupted;
// the decoder owns final Close after the producer and workers join.
func (p *localCSVParallel) abort() {
	if !p.normalEOF.Load() && p.interrupt != nil {
		p.abortOnce.Do(p.interrupt)
	}
}

func (p *localCSVParallel) watchAbort(ctx context.Context) func() {
	done := make(chan struct{})
	stop := context.AfterFunc(ctx, func() {
		defer close(done)
		p.abort()
	})
	return func() {
		if !stop() {
			<-done
		}
	}
}

// Non-MPool scratch is reserved before consuming any input. Vectors remain
// charged to the external operator's own pool. A refusal safely stays serial.
func (p *localCSVParallel) start(ctx context.Context, buf *batch.Batch, proc *process.Process) (bool, error) {
	p.proc = proc
	generation, err := proc.GetExecutionResourceBudget()
	if err != nil {
		return false, nil
	}
	p.replayReservation, err = generation.ReserveTransientMemory(localCSVChunkLimit)
	if err != nil {
		return false, nil
	}
	for p.workers >= 2 {
		// See docs/design/20261201-load-local-csv-pipeline.md for capacity bounds.
		p.reservation, err = generation.ReserveTransientMemory(uint64((7 + 194*p.workers) * localCSVChunkLimit))
		if err == nil {
			break
		}
		p.workers--
	}
	if p.workers < 2 {
		p.replayReservation.Release()
		p.replayReservation = nil
		return false, nil
	}
	p.ctx, p.cancel = context.WithCancel(ctx)
	p.stopClose = p.watchAbort(p.ctx)
	p.jobs = make(chan *localCSVSlot, p.workers)
	mp := p.param.outputPool(proc)
	for i := 0; i < 2*p.workers; i++ {
		s := &localCSVSlot{free: make(chan struct{}, 1), done: make(chan struct{}, 1), raw: make([]byte, 0, localCSVChunkLimit), bat: batch.NewWithSize(len(buf.Vecs))}
		p.slots = append(p.slots, s)
		for j, v := range buf.Vecs {
			s.bat.Vecs[j] = vector.NewVec(*v.GetType(), mp)
		}
		s.free <- struct{}{}
	}
	framer, err := newLocalCSVFramer(p.param.Extern, p.source, localCSVChunkLimit/2, localCSVChunkLimit, OneBatchMaxRow)
	if err != nil {
		return true, err
	}
	parsers := make([]*csvparser.CSVParser, p.workers)
	for i := range parsers {
		parsers[i], err = newCSVLoadParser(p.param.Extern, bytes.NewReader(nil))
		if err != nil {
			return true, err
		}
		parsers[i].SetWorkerFastPath(true)
	}
	for _, parser := range parsers {
		p.startWorker(parser)
	}
	p.wg.Add(1)
	go p.frame(framer)
	logutil.Infof("CSV parallel reader enabled workers=%d chunk_limit=%d local=%t codec=%s", p.workers, localCSVChunkLimit,
		p.param.Extern.Local, crt.GetCompressType(p.param.Extern.CompressType, p.param.Fileparam.Filepath))
	return true, nil
}
func (p *localCSVParallel) frame(f *localCSVFramer) {
	defer p.wg.Done()
	defer close(p.jobs)
	for seq := 0; ; seq++ {
		s := p.slots[seq%len(p.slots)]
		select {
		case <-p.ctx.Done():
			return
		case <-s.free:
		}
		var rows int
		s.raw, s.offset, rows, s.eof, s.err = f.next(s.raw)
		if s.err != nil {
			if f.capture.sourceErr == nil && p.ctx.Err() == nil {
				// Preserve the whole unpublished span. The authoritative parser decides
				// syntax/EOF/record-weight after earlier chunks have been consumed.
				s.handoff = true
				s.replay = f.capture.buf
				s.err = nil
			}
			s.done <- struct{}{}
			return
		}
		if rows == 0 {
			s.done <- struct{}{}
			return
		}
		select {
		case <-p.ctx.Done():
			return
		case p.jobs <- s:
		}
		if s.eof {
			return
		}
	}
}

// Snapshot operator state on the caller goroutine. External.Call can flush
// profile counters as soon as the first batch is ready, before a later
// worker has even started. Only the immutable configuration is shared.
func (p *localCSVParallel) startWorker(parser *csvparser.CSVParser) {
	param := *p.param
	param.ErrorMode = ExternalErrorMode{}
	fp := *param.Fileparam
	param.Fileparam = &fp
	param.colLoaders = nil
	param.colLoadersBat = nil
	param.colLoadersAttrs = nil
	p.wg.Add(1)
	go p.worker(parser, &param)
}

func (p *localCSVParallel) worker(parser *csvparser.CSVParser, param *ExternalParam) {
	defer p.wg.Done()
	for {
		select {
		case <-p.ctx.Done():
			return
		case s, ok := <-p.jobs:
			if !ok {
				return
			}
			s.err = p.parseChunk(parser, s, param)
			s.done <- struct{}{}
		}
	}
}
func (p *localCSVParallel) parseChunk(parser *csvparser.CSVParser, s *localCSVSlot, param *ExternalParam) error {
	if err := parser.ResetBoundedChunk(s.raw, localCSVChunkLimit); err != nil {
		return err
	}
	parser.SetPreserveBOM(s.offset != 0)
	s.bat.CleanOnlyData()
	for i := 0; ; i++ {
		if err := p.ctx.Err(); err != nil {
			return err
		}
		row, err := parser.Read(parser.LastRow)
		if err == nil {
			parser.LastRow = row
		}
		if err == io.EOF {
			s.bat.SetRowCount(i)
			return nil
		}
		if err != nil {
			return err
		}
		if i >= OneBatchMaxRow {
			return moerr.NewInternalError(p.ctx, "LOCAL CSV chunk row bound exceeded")
		}
		if err = getOneRowData(p.proc, s.bat, row, i, param); err != nil {
			return err
		}
	}
}
func (p *localCSVParallel) readBatch(ctx context.Context, buf *batch.Batch, proc *process.Process) (finished, admitted bool, err error) {
	if p.ctx == nil {
		admitted, err = p.start(ctx, buf, proc)
		if !admitted || err != nil {
			return false, admitted, err
		}
	}
	if p.serial != nil {
		finished, err = p.serial.makeBatchRows(proc, buf)
		if finished && err == nil {
			p.normalEOF.Store(true)
		}
		return finished, true, err
	}
	s := p.slots[p.next%len(p.slots)]
	select {
	case <-p.ctx.Done():
		return false, true, p.ctx.Err()
	case <-s.done:
	}
	if err = p.ctx.Err(); err != nil {
		return false, true, err
	}
	if s.err != nil {
		return false, true, s.err
	}
	if s.handoff {
		// frame closed jobs; all preceding slots were already consumed. Join before
		// dropping worker state. Replay includes source read-ahead, not just Pos().
		p.wg.Wait()
		reader := io.NopCloser(io.MultiReader(bytes.NewReader(s.replay), p.source))
		parser, parseErr := newCSVLoadParser(p.param.Extern, reader)
		if parseErr != nil {
			return false, true, parseErr
		}
		parser.SetPreserveBOM(s.offset != 0)
		p.serial = &CsvReader{param: p.param, reader: reader, plh: &ParseLineHandler{csvReader: parser}}
		p.freeSlots()
		p.reservation.Release()
		p.reservation = nil
		finished, err = p.serial.makeBatchRows(proc, buf)
		if finished && err == nil {
			p.normalEOF.Store(true)
		}
		return finished, true, err
	}
	rows := s.bat.RowCount()
	buf.Vecs, s.bat.Vecs = s.bat.Vecs, buf.Vecs
	buf.SetRowCount(rows)
	s.bat.SetRowCount(0)
	finished = s.eof
	p.next++
	s.free <- struct{}{}
	if finished {
		p.normalEOF.Store(true)
	}
	return finished, true, nil
}
func (p *localCSVParallel) freeSlots() {
	for _, s := range p.slots {
		s.bat.Clean(p.param.outputPool(p.proc))
		s.raw = nil
		s.replay = nil
	}
	p.slots = nil
}
func (p *localCSVParallel) close() error {
	if p.cancel != nil {
		p.cancel()
	}
	p.abort()
	p.wg.Wait()
	if p.stopClose != nil {
		p.stopClose()
		p.stopClose = nil
	}
	if p.serial != nil {
		_ = p.serial.Close()
		p.serial = nil
	}
	p.freeSlots()
	if p.reservation != nil {
		p.reservation.Release()
		p.reservation = nil
	}
	if p.replayReservation != nil {
		p.replayReservation.Release()
		p.replayReservation = nil
	}
	return p.source.Close()
}
