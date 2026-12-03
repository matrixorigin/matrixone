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

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
)

// start and end are physical file offsets. Overlapping entries share
// the same bytes even if the caller ordered them differently. Only ranges
// requiring buffered output are planned. A stream can reuse a covered range.
type s3ReadSpan struct {
	start, end int64
	data       []byte
}

const maxSerialRangeReads = 8

func coalescedReadSpans(entries []IOEntry) []s3ReadSpan {
	order := make([]int, 0, len(entries))
	for i := range entries {
		if !entries[i].done && !entries[i].hasStreamDestination() {
			order = append(order, i)
		}
	}
	slices.SortFunc(order, func(a, b int) int {
		return cmp.Compare(entries[a].Offset, entries[b].Offset)
	})
	var spans []s3ReadSpan
	for _, i := range order {
		entry := &entries[i]
		end := entry.Offset + entry.Size
		if n := len(spans); n > 0 && entry.Offset <= spans[n-1].end {
			span := &spans[n-1]
			span.end = max(span.end, end)
		} else {
			spans = append(spans, s3ReadSpan{start: entry.Offset, end: end})
		}
	}
	return spans
}

// Save a round trip across small gaps. Spend the limited extra GETs on
// the largest gaps, so one distant range cannot force an object-wide scan.
func readSparseWindows(ctx context.Context, spans []s3ReadSpan, file string, open func(context.Context, *int64, *int64) (io.ReadCloser, error)) error {
	gap := func(i int) int64 { return spans[i].start - spans[i-1].end }
	var cuts []int
	for i := 1; i < len(spans); i++ {
		if gap(i) >= minExpensiveRangeReadSpan {
			cuts = append(cuts, i)
		}
	}
	if len(cuts) >= maxSerialRangeReads {
		slices.SortFunc(cuts, func(a, b int) int { return cmp.Compare(gap(b), gap(a)) })
		cuts = cuts[:maxSerialRangeReads-1]
		slices.Sort(cuts)
	}
	start := 0
	for _, end := range append(cuts, len(spans)) {
		r, err := open(ctx, &spans[start].start, &spans[end-1].end)
		if err != nil {
			if isHTTPRangeNotSatisfiable(err) {
				return moerr.NewUnexpectedEOFNoCtx(file)
			}
			return err
		}
		err = readSparseEnvelope(ctx, r, spans[start:end], file)
		_ = r.Close()
		if err != nil {
			return err
		}
		start = end
	}
	return nil
}

// The stream starts at the first span. Consume each physical byte once,
// bounding memory by the requested ranges even when the gaps are large.
func readSparseEnvelope(ctx context.Context, reader io.Reader, spans []s3ReadSpan, file string) error {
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
