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

package fileservice

import (
	"bufio"
	"bytes"
	"cmp"
	"context"
	"io"
	"slices"
	"sort"
	"sync/atomic"
	"time"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
)

// start and end are physical file offsets. Overlapping entries share
// the same bytes even if the caller ordered them differently. Only ranges
// consumed in this batch are planned. A stream can reuse a covered range.
type s3ReadSpan struct {
	start, end int64
	data       []byte
}

// An open-ended entry needs an open-ended buffer. Subtraction avoids overflowing
// the end of an entry at a large file offset.
func (i *IOEntry) within(start int64, end *int64) bool {
	return i.Offset >= start && (end == nil || i.Size >= 0 && i.Offset <= *end && i.Size <= *end-i.Offset)
}

const maxSparseRangeReads = 8

// Match newHTTPClient: all clients using the default transport share a
// conservative budget across hosts. A dedicated transport has its own pool.
var defaultSparsePool = sparseReadPool{maxConns: int64(maxConnsPerHost)}

type sparseReadPool struct {
	maxConns int64        // HTTP limit for this transport, zero for non-HTTP backends
	active   atomic.Int64 // storage operations holding a semaphore permit
	extra    atomic.Int64 // additional GETs reserved by parallel batches
}

type sparseReadBudget struct {
	pool     *sparseReadPool
	capacity int64
}

func newSparseReadBudget(backend objectStorageBackend, connections int, concurrency int64) sparseReadBudget {
	if backend == objectStorageDisk || backend == objectStorageHDFS {
		return sparseReadBudget{new(sparseReadPool), concurrency}
	}
	pool := &defaultSparsePool
	if connections > 0 {
		pool = &sparseReadPool{maxConns: int64(connections)}
	}
	return sparseReadBudget{pool, min(pool.maxConns, concurrency)}
}

// A shared transport can run out of connections while the service still has
// storage permits. Compare shared activity with the HTTP limit. The smaller
// per-service budget only governs speculative reads.
func (p *sparseReadPool) httpAtCapacity() bool {
	return p != nil && p.maxConns > 0 && p.active.Load() >= p.maxConns
}

// One GET would run even on the serial path. Limit additional GETs to
// one eighth of capacity across batches, including simultaneous starts
// that cannot yet see each other's active requests. Also avoid prefetch
// above half load. Counting running reservations twice is conservative.
// Never queue for speculative capacity: a lost CAS falls back to serial.
func (b sparseReadBudget) tryReserve(windows int) bool {
	extra := int64(windows - 1)
	if extra > b.capacity/8 {
		return false
	}
	used := b.pool.extra.Load()
	return used+extra <= b.capacity/8 &&
		b.pool.active.Load()+used+int64(windows) <= b.capacity/2 &&
		b.pool.extra.CompareAndSwap(used, used+extra)
}

func (b sparseReadBudget) release(windows int) {
	b.pool.extra.Add(-int64(windows - 1))
}

// cuts holds the first span of each additional GET in file order.
type sparseReadPlan struct {
	spans []s3ReadSpan
	cuts  []int
}

func (b readBatch) sparsePlan() sparseReadPlan {
	entries := b.entries
	if b.hasWriters {
		if b.end == nil || *b.end-*b.start <= rangeReadSmall {
			return sparseReadPlan{}
		}
	} else if _, expensive := b.expensiveSpan(); !expensive {
		return sparseReadPlan{}
	}
	spans := make([]s3ReadSpan, 0, len(entries))
	for i := range entries {
		e := &entries[i]
		if !e.done && !e.streamsDirectly(len(entries)) {
			spans = append(spans, s3ReadSpan{start: e.Offset, end: e.Offset + e.Size})
		}
	}
	slices.SortFunc(spans, func(a, b s3ReadSpan) int { return cmp.Compare(a.start, b.start) })
	merged := spans[:0]
	for _, span := range spans {
		if n := len(merged); n > 0 && span.start <= merged[n-1].end {
			merged[n-1].end = max(merged[n-1].end, span.end)
		} else {
			merged = append(merged, span)
		}
	}

	// Writers can stream independent ranges. Coalesce small gaps without
	// downloading arbitrary holes solely to stay within a fixed GET count.
	if b.hasWriters {
		var cuts []int
		var skipped int64
		for i := 1; i < len(merged); i++ {
			gap := merged[i].start - merged[i-1].end
			if gap > rangeReadSmall-skipped {
				cuts = append(cuts, i)
				skipped = 0
			} else {
				skipped += gap
			}
		}
		return sparseReadPlan{spans: merged, cuts: cuts}
	}

	// Allocate at most seven extra GETs. Each must save at least one GET's
	// share of the large-range threshold. Tiny holes stay in the same request.
	gap := func(i int) int64 { return merged[i].start - merged[i-1].end }
	var top [maxSparseRangeReads]int
	cuts := top[:0]
	for i := 1; i < len(merged); i++ {
		size := gap(i)
		if size < minExpensiveRangeReadSpan/maxSparseRangeReads {
			continue
		}
		j := sort.Search(len(cuts), func(j int) bool { return gap(cuts[j]) < size })
		if j < maxSparseRangeReads-1 {
			cuts = slices.Insert(cuts, j, i)
			cuts = cuts[:min(len(cuts), maxSparseRangeReads-1)]
		}
	}
	slices.Sort(cuts)
	return sparseReadPlan{spans: merged, cuts: cuts}
}

// Look up the buffered extent and the physical GET that supplies it.
func (p sparseReadPlan) forEntry(entry *IOEntry) (*s3ReadSpan, []s3ReadSpan) {
	if len(p.spans) == 0 {
		return nil, nil
	}
	i := sort.Search(len(p.spans), func(i int) bool { return p.spans[i].end > entry.Offset })
	if i == len(p.spans) || !entry.within(p.spans[i].start, &p.spans[i].end) {
		return nil, nil
	}
	j := sort.Search(len(p.cuts), func(j int) bool { return p.cuts[j] > i })
	start, end := 0, len(p.spans)
	if j > 0 {
		start = p.cuts[j-1]
	}
	if j < len(p.cuts) {
		end = p.cuts[j]
	}
	return &p.spans[i], p.spans[start:end]
}

// Consume a window once. Buffer only requested bytes, even across a large gap.
func readSparseWindow(ctx context.Context, reader io.Reader, spans []s3ReadSpan, file string) error {
	source := &errorRecordingReader{Reader: reader}
	in := bufio.NewReader(source)
	var kept bytes.Buffer
	offset := spans[0].start
	for _, span := range spans {
		if err := ctx.Err(); err != nil {
			return err
		}
		_, err := io.CopyN(io.Discard, in, span.start-offset)
		if err == nil {
			_, err = io.CopyN(&kept, in, span.end-span.start)
		}
		if source.err != nil {
			return source.err
		}
		if err == io.EOF {
			return moerr.NewUnexpectedEOFNoCtx(file)
		}
		if err != nil {
			return err
		}
		offset = span.end
	}
	data := kept.Bytes()
	for i := range spans {
		size := spans[i].end - spans[i].start
		spans[i].data, data = data[:size:size], data[size:]
	}
	return ctx.Err()
}

const errBufferedReadStalled = errorStr("fileservice: insufficient progress reading object range")

// A trickle of bytes must not keep the merge leader alive indefinitely.
// Require 64 KiB per readWriteTimeout or completion. Only the reading goroutine
// owns the counter. A fired timer cancels just this GET and is never rearmed.
func watchBufferedRead(r io.Reader, cancel context.CancelCauseFunc) (io.Reader, *time.Timer) {
	timer := time.AfterFunc(readWriteTimeout, func() { cancel(errBufferedReadStalled) })
	var progress int
	return readerFunc(func(p []byte) (int, error) {
		n, err := r.Read(p)
		progress += n
		if progress >= 64<<10 && timer.Stop() {
			timer.Reset(readWriteTimeout)
			progress = 0
		}
		return n, err
	}), timer
}

// Run only before delivery, after all readers from the first attempt close.
// Restart from the beginning under the same merge leader. Resuming at a byte
// offset could splice two versions of the object.
func retryStalledRead(ctx context.Context, read func() error) error {
	err := read()
	if err != errBufferedReadStalled {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	return read()
}
