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
)

// SupportsBoundaryScan reports whether the boundary-only scanner implements
// this dialect. Call once before consuming input; other dialects use ScanRecord.
func (parser *CSVParser) SupportsBoundaryScan() bool {
	if parser.shouldParseHeader || parser.cfg.Header || len(parser.comment) != 0 || len(parser.startingBy) != 0 ||
		parser.cfg.SkipWhitespaceRecords || parser.allowEmptyLine || !parser.unescapedQuote ||
		len(parser.comma) != 1 || len(parser.quote) != 1 || parser.quote[0] != '"' ||
		len(parser.newLine) != 1 || parser.newLine[0] != '\n' || (parser.escapedBy != "" && parser.escapedBy != "\\") {
		return false
	}
	c := parser.comma[0]
	return c > 0 && c < 128 && c != '"' && c != '\\' && c != '\r' && c != '\n'
}

// ScanRecordBoundary advances to the same successful record boundaries as
// ScanRecord for a dialect admitted by SupportsBoundaryScan. Use an exclusive
// coordinator parser: it intentionally does not populate field buffers or line
// metadata, and must not be mixed with Read/ScanRecord on that input stream.
// Workers perform the sole full parse of the captured raw records.
func (parser *CSVParser) ScanRecordBoundary() error {
	if parser.cfg.Context != nil {
		if err := parser.cfg.Context.Err(); err != nil {
			return err
		}
	}
	for {
		if err := parser.boundaryEnsure(); err != nil {
			return err
		}
		// Common records need neither field tokenization nor a state transition per
		// separator. On a failed check leave the original cursor untouched, so the
		// slow path can correctly determine whether a quote starts a field.
		if end := bytes.IndexByte(parser.buf, '\n'); end >= 0 {
			line := parser.buf[:end]
			if bytes.IndexByte(line, '"') < 0 && (parser.escapedBy == "" || bytes.IndexByte(line, '\\') < 0) {
				blank := end == 0 || (end == 1 && line[0] == '\r')
				parser.boundarySkip(end + 1)
				if blank {
					continue
				}
				return nil
			}
		}
		return parser.scanBoundarySpecial()
	}
}

// These helpers deliberately do not use skipBytes/readUntil: their physical
// line counting and record-buffer construction are unnecessary for framing.
func (parser *CSVParser) boundarySkip(n int) { parser.buf = parser.buf[n:]; parser.pos += int64(n) }
func (parser *CSVParser) boundaryEnsure() error {
	if len(parser.buf) > 0 {
		return nil
	}
	if err := parser.readBlock(); err != nil {
		return err
	}
	if len(parser.buf) == 0 {
		return io.EOF
	}
	return nil
}
func (parser *CSVParser) boundaryEscape() error {
	if err := parser.boundaryEnsure(); err != nil {
		if err == io.EOF {
			return errDanglingBackslash
		}
		return err
	}
	parser.boundarySkip(1)
	return nil
}

func (parser *CSVParser) scanBoundarySpecial() error {
	const (
		fieldStart = iota
		unquoted
		quoted
		afterQuoted
	)
	state := fieldStart
	start := parser.pos
	onlyCR := false
	for {
		if err := parser.boundaryEnsure(); err != nil {
			if err != io.EOF {
				return err
			}
			if state == quoted {
				return errUnterminatedQuotedField
			}
			if parser.pos == start {
				return io.EOF
			}
			return nil // A final nonempty record, including an ordinary CR at EOF.
		}
		stop := &parser.unquoteByteSet
		if state == quoted {
			stop = &parser.quoteByteSet
		}
		n := IndexAnyByte(parser.buf, stop)
		if n < 0 {
			n = len(parser.buf)
		}
		if n > 0 {
			if state != quoted {
				if state == afterQuoted {
					return errUnexpectedQuoteField
				}
				onlyCR = parser.pos == start && n == 1 && parser.buf[0] == '\r'
				state = unquoted
			}
			parser.boundarySkip(n)
			continue
		}
		c := parser.buf[0]
		parser.boundarySkip(1)
		if state == quoted {
			if c == '"' {
				if err := parser.boundaryEnsure(); err != nil {
					if err == io.EOF {
						return nil
					} // This quote closes the final field.
					return err
				}
				switch parser.buf[0] {
				case '"':
					parser.boundarySkip(1) // Doubled quote takes precedence over closure.
				case parser.comma[0], '\n':
					state = afterQuoted
				case '\r':
					// Match tryPeekNewLine's CR consumption even without a following LF.
					parser.boundarySkip(1)
					state = afterQuoted
				default: // Under UnescapedQuote this is literal text INSIDE the field.
				}
			} else {
				if err := parser.boundaryEscape(); err != nil {
					return err
				}
			}
			continue
		}
		switch c {
		case '\n':
			blank := parser.pos-start == 1 || (parser.pos-start == 2 && onlyCR)
			if !blank {
				return nil
			}
			start = parser.pos
			state = fieldStart
			onlyCR = false
		case parser.comma[0]:
			state = fieldStart
		case '"':
			if state == fieldStart {
				state = quoted
			}
			// Mid-field quote is literal; AFTER_QUOTED retains its stricter state.
		default: // Backslash (only present in the stop set when escaping is enabled).
			if err := parser.boundaryEscape(); err != nil {
				return err
			}
			if state == afterQuoted {
				return errUnexpectedQuoteField
			}
			state = unquoted
		}
	}
}
