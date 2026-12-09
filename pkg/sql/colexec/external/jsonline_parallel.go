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
	"context"
	"io"
	"math"
	"slices"
	"strings"
	"sync"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	moruntime "github.com/matrixorigin/matrixone/pkg/common/runtime"
	"github.com/matrixorigin/matrixone/pkg/common/util"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/bytejson"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/logutil"
	pbplan "github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/crt"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	"github.com/matrixorigin/matrixone/pkg/util/json"
	"github.com/matrixorigin/matrixone/pkg/vm/pipeline"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
)

const (
	jsonLineGroupRows         = 256
	jsonLineParcelBytes       = 1 << 20
	jsonLineWorkerBytes       = 4 << 20
	jsonLineWorkerReservation = jsonLineRangeSize + jsonLineParcelBytes + jsonLineWorkerBytes
)

type jsonLineConvertEvent struct {
	seq, segment, worker, rows int
	bytes                      uint64
	begin                      bool
}

type jsonLineParallel struct {
	input               *jsonLineInput
	reservation         *process.ExecutionTransientMemoryReservation
	candidates          int
	requested, workers  int
	fileIndex           int
	budgetLimited       bool
	proc                *process.Process
	pool                *mpool.MPool
	wg                  sync.WaitGroup
	cpu                 chan struct{}
	framing             jsonLineFramingReader
	free, jobs, ordered chan *jsonLineConvertSlot
	slots               []jsonLineConvertSlot
	terminal            error // Published by closing ordered.
	observe             func(context.Context, jsonLineConvertEvent)
	testConfig          moruntime.LoadDataTestConfig

	// Only the ordered consumer (also the caller of the synchronous path)
	// confirms ranges or reports the file outcome.
	fences jsonLineFences
	jsonLinePublication
	success bool
	failure error
}

type jsonLinePublication struct {
	cuts                []int64
	lastPos, pendingCut int64
}

type jsonLineConvertSlot struct {
	param        ExternalParam
	records      []framedJSONLine
	bat          *batch.Batch
	done         chan struct{}
	seq, segment int
	bytes        uint64
	lastPos, cut int64
	err          error
}

type framedJSONLine struct {
	record parsedJSONLine
	rowIdx int // Index in the legacy physical CSV batch, for error messages.
}

func (p *jsonLineParallel) reserve() {
	budget, err := p.proc.GetExecutionResourceBudget()
	if err == nil {
		if available, capErr := budget.AvailableMemory(); capErr == nil && available/jsonLineWorkerReservation < uint64(p.workers) {
			p.workers = max(1, int(available/jsonLineWorkerReservation))
			p.budgetLimited = p.requested > 1
		}
		for p.workers >= 2 {
			p.reservation, err = budget.ReserveTransientMemory(uint64(p.workers) * jsonLineWorkerReservation)
			if err == nil {
				return
			}
			p.workers--
			p.budgetLimited = true
		}
	} else if p.workers >= 2 {
		p.workers = 1
		p.budgetLimited = true
	}
}

func (r *CsvReader) openParallelJSONLine(param *ExternalParam, proc *process.Process) (_ bool, err error) {
	// This is a coordinator-local LOAD entry. Keep the full-file contract
	// explicit even if a caller hand constructs its execution parameters.
	if param.Extern.ExternType != int32(pbplan.ExternType_LOAD) ||
		param.Extern.Format != tree.JSONLINE || !param.Extern.Strict || !param.Extern.Parallel ||
		param.Extern.Local || param.Extern.ScanType == tree.INLINE ||
		crt.GetCompressType(param.Extern.CompressType, param.Fileparam.Filepath) != tree.NOCOMPRESS ||
		param.Extern.FileStartOff < 0 || uint64(param.JSONLineReaders) > math.MaxUint64/jsonLineWorkerReservation {
		return false, moerr.NewInternalError(proc.Ctx, "invalid strict JSONLINE reader configuration")
	}
	p := &jsonLineParallel{
		input: newJSONLineInput(proc), proc: proc, pool: param.outputPool(proc),
		candidates: max(param.JSONLineCandidates, param.JSONLineReaders),
		requested:  param.JSONLineReaders, workers: param.JSONLineReaders, fileIndex: param.Fileparam.FileIndex,
		testConfig: r.jsonLineTestConfig,
	}
	r.jsonLine = p
	opened := false
	defer func() {
		if !opened {
			p.failure = err
			_ = r.Close()
		}
	}()
	p.reserve()
	p.input.observe = r.observeJSONLineRead
	p.observe = r.observeJSONLineConvert
	err = p.input.open(param, p.workers)
	p.lastPos = p.input.start
	if err != nil {
		return false, err
	}
	if p.input.start >= p.input.size {
		p.success = true
		return true, nil
	}

	param.FileOffset = []int64{p.input.start, -1}
	p.fences = newJSONLineFences(p.input.start, p.input.size, int64(p.workers))
	r.reader = p.input
	var reader io.Reader = p.input
	if p.workers >= 2 && jsonLineCanConvertInParallel(param) {
		p.cpu = make(chan struct{}, p.workers)
		p.framing.p = p
		reader = &p.framing
	}
	extern := *param.Extern
	extern.Ctx = p.input.ctx
	csv, err := newCSVLoadParser(&extern, reader)
	if err != nil {
		return false, err
	}
	r.plh = &ParseLineHandler{csvReader: csv}
	rangeSize := int64(jsonLineRangeSize)
	if r.jsonLineTestRangeSize > 0 {
		rangeSize = min(rangeSize, r.jsonLineTestRangeSize)
	}
	p.input.startRanges(p.workers, rangeSize)
	opened = true
	return false, nil
}

func jsonLineCanConvertInParallel(param *ExternalParam) bool {
	if param.ErrorMode.WantLine || param.ErrorMode.Tolerate {
		return false
	}
	for _, col := range param.Cols {
		if col != nil && (col.Typ.Id == int32(types.T_geometry) || col.Typ.Id == int32(types.T_geometry32)) {
			// Geometry conversion resolves a session variable through proc.
			return false
		}
	}
	return true
}

// The framer holds one CPU permit while parsing. Waiting for input never
// consumes a permit needed by a conversion worker.
type jsonLineFramingReader struct {
	p    *jsonLineParallel
	held bool
}

func (r *jsonLineFramingReader) acquire() error {
	select {
	case r.p.cpu <- struct{}{}:
		r.held = true
		return nil
	case <-r.p.input.ctx.Done():
		return r.p.input.ctx.Err()
	}
}

func (r *jsonLineFramingReader) release() {
	if r.held {
		<-r.p.cpu
		r.held = false
	}
}

func (r *jsonLineFramingReader) Read(dst []byte) (int, error) {
	r.release()
	n, err := r.p.input.Read(dst)
	if cancelErr := r.acquire(); cancelErr != nil {
		return 0, cancelErr
	}
	return n, err
}

type jsonLineFences struct {
	size, base, remainder, parts int64
	next, target                 int64
}

func newJSONLineFences(start, size, parts int64) jsonLineFences {
	base, remainder := (size-start)/parts, (size-start)%parts
	return jsonLineFences{
		size: size, base: base, remainder: remainder, parts: parts,
		next: 1, target: start + base + min(1, remainder),
	}
}

func (f *jsonLineFences) cut(end int64) bool {
	if f.next >= f.parts || end < f.target || end >= f.size {
		return false
	}
	for f.next < f.parts && end >= f.target {
		f.next++
		f.target += f.base
		if f.next <= f.remainder {
			f.target++
		}
	}
	return true
}

func (p *jsonLinePublication) publish(pos, cut int64) {
	if p.pendingCut != 0 {
		p.cuts = append(p.cuts, p.pendingCut)
	}
	p.lastPos, p.pendingCut = pos, cut
}

func (p *jsonLineParallel) start(r *CsvReader, buf *batch.Batch) {
	p.free = make(chan *jsonLineConvertSlot, p.workers)
	p.jobs = make(chan *jsonLineConvertSlot, p.workers)
	p.ordered = make(chan *jsonLineConvertSlot, p.workers)
	p.slots = make([]jsonLineConvertSlot, p.workers)

	for i := range p.slots {
		s := &p.slots[i]
		s.bat = batch.NewWithSize(len(buf.Vecs))
		for j, v := range buf.Vecs {
			s.bat.Vecs[j] = vector.NewVec(*v.GetType(), p.pool)
		}
		s.records = make([]framedJSONLine, 0, jsonLineGroupRows)
		s.done = make(chan struct{}, 1)
		s.param.ExParamConst = r.param.ExParamConst
		s.param.Ctx = p.input.ctx
		fp := *r.param.Fileparam
		s.param.Fileparam = &fp
		s.param.outputMP = p.pool
		p.free <- s
		p.wg.Go(func() { p.worker(i) })
	}
	p.wg.Go(func() { p.frame(r) })
}

func (p *jsonLineParallel) worker(worker int) {
	for {
		select {
		case <-p.input.ctx.Done():
			return
		case slot, ok := <-p.jobs:
			if !ok {
				return
			}
			slot.err = p.convert(slot, worker)
			slot.done <- struct{}{}
		}
	}
}

func (p *jsonLineParallel) convert(slot *jsonLineConvertSlot, worker int) error {
	return pipeline.RunWithPanicRecovery(p.input.ctx, func() error {
		return p.convertGroup(slot, worker)
	})
}

func (p *jsonLineParallel) convertGroup(slot *jsonLineConvertSlot, worker int) error {
	select {
	case p.cpu <- struct{}{}:
		defer func() { <-p.cpu }()
	case <-p.input.ctx.Done():
		return p.input.ctx.Err()
	}
	rows := len(slot.records)
	if p.observe != nil {
		event := jsonLineConvertEvent{
			seq: slot.seq, segment: slot.segment, worker: worker, rows: rows, bytes: slot.bytes, begin: true,
		}
		p.observe(p.input.ctx, event)
		defer func() {
			event.begin = false
			p.observe(p.input.ctx, event)
		}()
	}
	slot.bat.CleanOnlyData()
	for i := range slot.records {
		if err := p.input.ctx.Err(); err != nil {
			return err
		}
		row := slot.records[i]
		slot.records[i] = framedJSONLine{} // mapFields consumes the node even on error.
		fields, err := row.record.mapFields(p.input.ctx, &slot.param, slot.param.Attrs, slot.param.Cols)
		if err != nil {
			return err
		}
		if err := getOneRowData(p.proc, slot.bat, fields, row.rowIdx, &slot.param); err != nil {
			return err
		}
	}
	slot.records = slot.records[:0]
	slot.bat.SetRowCount(rows)
	return nil
}

type jsonLineFramer struct {
	*CsvReader
	permit      *jsonLineFramingReader
	legacyRow   int
	legacyBytes uint64
}

func (f *jsonLineFramer) next() (row framedJSONLine, end int64, err error) {
	if err := f.permit.acquire(); err != nil {
		return row, 0, err
	}
	defer f.permit.release()
	csv := f.plh.csvReader
	for {
		if err := f.permit.p.input.ctx.Err(); err != nil {
			return row, 0, err
		}
		fields, err := csv.Read(csv.LastRow)
		csv.LastRow = fields
		if err != nil {
			return row, 0, err
		}
		if f.skipInitialLine() {
			continue
		}
		var bytes uint64
		for _, field := range fields {
			bytes += uint64(len(field.Val))
		}
		row.rowIdx = f.legacyRow
		f.legacyRow++
		f.legacyBytes += bytes
		if f.legacyRow == OneBatchMaxRow || f.legacyBytes >= f.param.maxBatchSize {
			f.legacyRow, f.legacyBytes = 0, 0
		}
		record, complete, err := f.parseJSONLineFragment(f.permit.p.input.ctx, fields[0].Val)
		if err != nil {
			return row, 0, err
		}
		if complete {
			row.record = record
			return row, f.permit.p.input.start + csv.Pos(), nil
		}
	}
}

func (p *jsonLineParallel) frame(r *CsvReader) {
	defer close(p.ordered)
	defer close(p.jobs)
	var pending framedJSONLine
	defer func() { pending.record.node.Free() }()
	f := jsonLineFramer{CsvReader: r, permit: &p.framing}
	p.terminal = pipeline.RunWithPanicRecovery(p.input.ctx, func() error {
		return p.frameGroups(&f, &pending)
	})
}

func (p *jsonLineParallel) frameGroups(f *jsonLineFramer, pending *framedJSONLine) error {
	var slot *jsonLineConvertSlot
	var seq, segment int
	var parcel uint64
	parcelLimit := jsonLineParcelBytes - uint64(min(jsonLineGroupRows, OneBatchMaxRow))*uint64(util.UnsafeSizeOf[framedJSONLine]())
	send := func() bool {
		select {
		case p.ordered <- slot:
		case <-p.input.ctx.Done():
			return false
		}
		slot = nil
		seq++
		parcel = 0
		return true
	}
	dispatch := func() bool {
		select {
		case p.jobs <- slot:
			return send()
		case <-p.input.ctx.Done():
			return false
		}
	}
	for {
		row, pos, err := f.next()
		if err != nil {
			if slot != nil && !dispatch() {
				return p.input.ctx.Err()
			}
			if err == io.EOF {
				err = f.jsonLineEOF(p.input.ctx)
			}
			return err
		}
		*pending = row
		bytes := uint64(len(row.record.raw))
		cost, fits := jsonLineParcelCost(row.record, len(f.param.Attrs))
		fits = fits && cost <= parcelLimit && bytes <= f.param.maxBatchSize
		if slot != nil && (!fits || parcel+cost > parcelLimit || slot.bytes+bytes > f.param.maxBatchSize) {
			if !dispatch() {
				return p.input.ctx.Err()
			}
		}
		if slot == nil {
			select {
			case slot = <-p.free:
			case <-p.input.ctx.Done():
				return p.input.ctx.Err()
			}
			slot.seq, slot.segment, slot.bytes, slot.cut = seq, segment, 0, 0
		}
		parcel += cost
		slot.bytes += bytes
		slot.lastPos = pos
		if p.fences.cut(pos) {
			slot.cut = pos
			segment++
		}
		if fits {
			row.record.raw = strings.Clone(row.record.raw)
		}
		slot.records = append(slot.records, row)
		*pending = framedJSONLine{}
		if !fits {
			// Oversized or nested records stay with the framer and use the
			// original conversion. No parser read can invalidate their text.
			slot.err = p.convert(slot, -1)
			slot.done <- struct{}{}
			if !send() {
				return p.input.ctx.Err()
			}
		} else if slot.cut != 0 || slot.bytes == f.param.maxBatchSize ||
			len(slot.records) == min(jsonLineGroupRows, OneBatchMaxRow) {
			if !dispatch() {
				return p.input.ctx.Err()
			}
		}
	}
}

// Capacity, including retained backing from pooled groups, controls admission.
// Large or nested values use the synchronous path. The separate scratch
// guard covers field storage, scalar encoding/decoding and repeated columns.
func jsonLineParcelCost(record parsedJSONLine, attrs int) (uint64, bool) {
	if len(record.raw) > jsonLineParcelBytes {
		return 0, false
	}
	raw := uint64(len(record.raw))
	cost := raw + 256 // Allocation rounding and root scalar.
	fields := uint64(max(attrs, record.fieldCount))
	if fields > jsonLineWorkerBytes/128 {
		return 0, false
	}
	scratch := 4096 + 128*fields + 128*raw*max(uint64(attrs), 1)
	if scratch > jsonLineWorkerBytes {
		return 0, false
	}
	if g, ok := record.node.V.(*bytejson.Group); ok {
		cost += uint64(util.UnsafeSizeOf[bytejson.Group]()) + uint64(cap(g.Keys))*uint64(util.UnsafeSizeOf[string]()) +
			uint64(cap(g.Values))*uint64(util.UnsafeSizeOf[bytejson.Node]())
		for _, key := range g.Keys {
			cost += uint64(len(key)) + 32
		}
		for _, node := range g.Values {
			cost += 32 // interface payload and allocation rounding
			switch v := node.V.(type) {
			case *bytejson.Group:
				return 0, false
			case string:
				cost += uint64(len(v))
			case json.Number:
				cost += uint64(len(v))
			}
		}
	}
	return cost, cost <= jsonLineParcelBytes
}

func (p *jsonLineParallel) readBatch(ctx context.Context, r *CsvReader, buf *batch.Batch) (bool, error) {
	if p.ordered == nil {
		if buf == nil || buf.VectorCount() == 0 {
			return false, moerr.NewInternalError(ctx, "external CSV reader requires at least one materialized column")
		}
		p.start(r, buf)
	}
	select {
	case <-ctx.Done():
		return false, ctx.Err()
	case <-p.input.ctx.Done():
		return false, p.input.ctx.Err()
	case slot, ok := <-p.ordered:
		if !ok {
			if err := p.input.ctx.Err(); err != nil {
				return false, err
			}
			p.success = p.terminal == nil
			return p.success, p.terminal
		}
		select {
		case <-ctx.Done():
			return false, ctx.Err()
		case <-p.input.ctx.Done():
			return false, p.input.ctx.Err()
		case <-slot.done:
		}
		if err := p.input.ctx.Err(); err != nil {
			return false, err
		}
		if slot.err != nil {
			return false, slot.err
		}
		buf.Vecs, slot.bat.Vecs = slot.bat.Vecs, buf.Vecs
		buf.SetRowCount(slot.bat.RowCount())
		p.publish(slot.lastPos, slot.cut)
		p.free <- slot
		return false, nil
	}
}

func (p *jsonLineParallel) close() {
	if !p.success && p.failure == nil {
		p.failure = context.Cause(p.input.ctx)
		if p.failure == nil {
			p.failure = context.Canceled
		}
	}
	p.input.cancel()
	p.wg.Wait()
	p.input.close()
	for i := range p.slots {
		s := &p.slots[i]
		for _, item := range s.records {
			item.record.node.Free()
		}
		s.records = nil
		if s.bat != nil {
			s.bat.Clean(p.pool)
		}
	}
	if p.reservation != nil {
		p.reservation.Release()
	}
	var reasons []string
	if p.requested < p.candidates {
		reasons = append(reasons, "coordinator_reader_limit")
	}
	if p.budgetLimited {
		reasons = append(reasons, "transient_memory_budget")
	}
	if p.input.reason != "" {
		reasons = append(reasons, p.input.reason)
	}
	if p.success && len(p.input.ranges) > 0 && len(p.input.ranges) < p.workers {
		reasons = append(reasons, "insufficient_raw_ranges")
	}
	if p.success && p.workers > 1 && len(p.cuts)+1 < p.workers {
		reasons = append(reasons, "insufficient_record_boundaries")
	}
	readers := len(p.input.ranges)
	if p.input.stream != nil {
		readers = 1
	}
	converters := cap(p.cpu)
	if converters == 0 && p.input.start < p.input.size {
		converters = 1
		if p.workers > 1 {
			reasons = append(reasons, "synchronous_conversion")
		}
	}
	segments := len(p.cuts)
	if p.lastPos > p.input.start {
		segments++
	}
	logf := logutil.Infof
	if len(reasons) > 0 {
		logf = logutil.Warnf
	}
	logf("strict JSONLINE parallel LOAD statement=%s file_index=%d requested=%d planned=%d admitted=%d raw_readers=%d convert_workers=%d logical_segments=%d last_published=%d success=%t reasons=%s",
		p.proc.GetStmtProfile().GetStmtId(), p.fileIndex, p.candidates, p.requested, p.workers,
		readers, converters, segments, p.lastPos, p.success, strings.Join(reasons, ","))

	if observe := p.testConfig.OnJSONLineFinish; observe != nil {
		observe(moruntime.LoadJSONLineResult{
			Candidates: p.candidates, Planned: p.requested, Admitted: p.workers,
			RawReaders: readers, ConvertWorkers: converters, Start: p.input.start, Size: p.input.size,
			LastPublished: p.lastPos, Cuts: slices.Clone(p.cuts), Reasons: reasons, Err: p.failure,
		})
	}
	if observe := p.testConfig.OnRanges; p.success && observe != nil {
		offsets := make([]int64, 0, 2*(len(p.cuts)+1))
		offsets = append(offsets, p.input.start)
		for _, cut := range p.cuts {
			offsets = append(offsets, cut, cut)
		}
		observe(p.requested, append(offsets, -1))
	}
}

// jsonLineEOF is shared by the parallel framer and synchronous converter.
// r3 guarantees that the source supplies authentic final bytes before EOF.
func (r *CsvReader) jsonLineEOF(ctx context.Context) error {
	if err := r.reader.Close(); err != nil {
		if r.jsonLine == nil {
			logutil.Errorf("close file failed. err:%v", err)
		}
		return err
	}
	r.reader = nil
	r.plh = nil
	if len(r.pending.data) != 0 && !r.param.ErrorMode.Tolerate {
		return moerr.NewInvalidInput(ctx, "incomplete json record")
	}
	return nil
}
