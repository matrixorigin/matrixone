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

package csvparser

import (
	"bytes"
	"io"
	"strings"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/util"
)

// SetWorkerFastPath enables the worker Read path. Call before
// reading, with configuration immutable for the parser lifetime. Reset retains
// this choice. Returned fields borrow parser storage until the next Read/Reset;
// callers must materialize or copy them before advancing the parser.
func (parser *CSVParser) SetWorkerFastPath(enabled bool) {
	parser.workerFast = enabled
	parser.workerPlain = enabled && parser.SupportsBoundaryScan() && !parser.cfg.TrimLastSep
	parser.workerEscapedNull = parser.escapedBy + `N`
}

func (parser *CSVParser) isEscapedNull(s string) bool {
	if parser.workerFast {
		return s == parser.workerEscapedNull
	}
	return s == parser.escapedBy+`N` // Preserve the legacy control's hot path.
}

// readPlainWorkerRow accepts only complete, ordinary LF records in the current
// buffer. Rejected candidates leave the cursor untouched for readRow. In
// particular, legacy CR trimming and final/cross-buffer records stay there.
func (parser *CSVParser) readPlainWorkerRow(row []Field) ([]Field, bool, error) {
	if parser.cfg.Context != nil {
		if err := parser.cfg.Context.Err(); err != nil {
			return nil, true, err
		}
	}
	for {
		if len(parser.buf) == 0 {
			parser.recordStartLine = parser.lineNo
			if err := parser.readBlock(); err != nil {
				return nil, true, err
			}
			if len(parser.buf) == 0 {
				return nil, true, io.EOF
			}
		}
		end := bytes.IndexByte(parser.buf, '\n')
		if end < 0 {
			return nil, false, nil
		}
		line := parser.buf[:end]
		if bytes.IndexByte(line, '"') >= 0 || bytes.IndexByte(line, '\r') >= 0 ||
			(parser.escapedBy != "" && bytes.IndexByte(line, '\\') >= 0) {
			return nil, false, nil
		}
		// Plain LF records weigh content plus one per field; each separator
		// replaces one content byte with exactly one field surcharge.
		if end > 0 && int64(end)+1 > parser.maxRecordSize() {
			return nil, true, parser.recordSizeLimitError(int64(end) + 1)
		}
		parser.recordStartLine = parser.lineNo
		parser.lineNo++
		parser.pos += int64(end + 1)
		parser.buf = parser.buf[end+1:]
		if end == 0 {
			parser.recordStartLine = parser.lineNo
			continue
		}
		// No refill is allowed after borrowing this span. Vector materialization
		// in the owning worker completes before its next Read call.
		text := util.UnsafeBytesToString(line)
		row = row[:0]
		// Exact field-count allocation avoids append growth in this hot path.
		fields := bytes.Count(line, parser.comma) + 1
		if cap(row) < fields {
			row = make([]Field, 0, fields)
		}
		for {
			end := strings.IndexByte(text, parser.comma[0])
			field := text
			if end >= 0 {
				field = text[:end]
			}
			value, null, err := parser.unescapeString(field, false)
			if err != nil {
				return nil, true, err
			}
			row = append(row, Field{Val: value, IsNull: null})
			if end < 0 {
				return row, true, nil
			}
			text = text[end+1:]
		}
	}
}

// ResetBoundedChunk is for a worker whose owner has reserved its scratch
// memory. All subsequent input comes from this immutable bounded byte span.
// It keeps parser growth independent of the runtime's append growth policy.
func (parser *CSVParser) ResetBoundedChunk(raw []byte, limit int) error {
	if limit <= 0 || len(raw) > limit || (parser.workerChunkLimit != 0 && parser.workerChunkLimit != limit) {
		return moerr.NewInternalErrorNoCtx("invalid bounded CSV worker input")
	}
	if parser.workerChunkLimit == 0 {
		parser.workerChunkLimit = limit
		// Each buffer can hold the entire input, so readBlock cannot grow it.
		parser.remainBuf = bytes.NewBuffer(make([]byte, 0, limit))
		parser.appendBuf = bytes.NewBuffer(make([]byte, 0, limit))
	}
	parser.Reset(bytes.NewReader(raw))
	return nil
}

// Bound each retained backing allocation and the old/new growth overlap.
// Every record byte/index comes from at most workerChunkLimit raw bytes; one
// extra index covers the last empty field. Ordinary serial readers are unchanged.
func growWorkerSlice[T any](s []T, need, limit int) []T {
	if limit == 0 || need <= cap(s) {
		return s
	}
	if need > limit+1 {
		panic("CSV worker exceeded bounded input")
	}
	capacity := min(limit+1, max(need, 2*cap(s)))
	next := make([]T, len(s), capacity)
	copy(next, s)
	return next
}
func (parser *CSVParser) appendWorkerBytes(dst, content []byte) []byte {
	dst = growWorkerSlice(dst, len(dst)+len(content), parser.workerChunkLimit)
	return append(dst, content...)
}
