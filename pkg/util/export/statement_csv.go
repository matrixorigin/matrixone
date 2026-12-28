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
	"bufio"
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"io"
	"unicode"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/fileservice"
	"github.com/matrixorigin/matrixone/pkg/logutil"
	db_holder "github.com/matrixorigin/matrixone/pkg/util/export/etl/db"
	"github.com/matrixorigin/matrixone/pkg/util/export/table"
	"go.uber.org/zap"
)

type statementCSVRecovery struct {
	fs              fileservice.FileService
	path            string
	columns         []table.Column
	diagnostics     []int
	started         bool
	firstArchivedID string
}

var errArchivedStatementRow = moerr.NewInternalErrorNoCtx("statement CSV record archived")

func isStatementDiagnostic(name string) bool {
	return name == "exec_plan" || name == "statement" || name == "error"
}
func renderLargeDiagnostic(name, prefix string, decodedBytes int) string {
	if name == "exec_plan" {
		return string(db_holder.StatementInfoPlanSummary(decodedBytes))
	}
	return db_holder.CapStatementInfoText(prefix, db_holder.StatementInfoTextLimit)
}

func openCSVRange(ctx context.Context, fs fileservice.FileService, path string, offset, size int64, policy fileservice.Policy) (io.ReadCloser, error) {
	var raw io.ReadCloser
	vec := fileservice.IOVector{FilePath: path, Policy: policy, Entries: []fileservice.IOEntry{{Offset: offset, Size: size, ReadCloserForRead: &raw}}}
	if err := fs.Read(ctx, &vec); err != nil {
		return nil, err
	}
	return raw, nil
}

// Only the input-budget error enters this path. The original object is immutable
// and is retained on any I/O or transaction error. Archive the exact source
// bytes before handing a storage-sized rendition to the existing fenced replay.
func (s *ContentReader) recoverStatementRecord(start int64) ([]string, error) {
	src := s.statement
	raw, err := openCSVRange(s.ctx, src.fs, src.path, start, -1, fileservice.SkipAllCache)
	if err != nil {
		return nil, err
	}
	// Keep the buffered lookahead for the next normal record.
	input := &recordInput{ctx: s.ctx, raw: raw, offset: start, remaining: -1}
	buf := bufio.NewReader(input)
	fields, usable, scanErr := readLargeStatementRow(buf, src.columns)
	end := input.offset - int64(buf.Buffered())
	if scanErr != nil {
		raw.Close()
		return nil, errors.Join(moerr.NewInternalErrorf(s.ctx, "reading statement CSV at byte %d", start), scanErr)
	}
	if end <= start {
		raw.Close()
		return nil, io.ErrUnexpectedEOF
	}
	if err = src.preserve(s.ctx, start, end, usable); err != nil {
		raw.Close()
		return nil, err
	}
	s.raw.Close()
	s.raw, s.input, s.buffer = raw, input, buf
	s.reader = newETLCSVDecoder(buf)
	if !usable {
		if !src.started && len(fields) > 0 {
			src.firstArchivedID = fields[0]
		}
		src.started = true
		return nil, errArchivedStatementRow
	}
	return fields, nil
}

func (src *statementCSVRecovery) preserve(ctx context.Context, start, end int64, renderable bool) error {
	dst := fmt.Sprintf("%s.%d-%d.rejected", src.path, start, end)
	if err := src.archive(ctx, dst, start, end-start); err != nil {
		return err
	}
	logutil.Warn("preserved oversized statement CSV record", zap.String("path", src.path), zap.String("archive", dst), zap.Int64("offset", start), zap.Int64("bytes", end-start), zap.Bool("row_renderable", renderable))
	return nil
}

func (src *statementCSVRecovery) archive(ctx context.Context, path string, offset, size int64) error {
	raw, err := openCSVRange(ctx, src.fs, src.path, offset, size, fileservice.SkipAllCache)
	if err != nil {
		return err
	}
	defer raw.Close()
	// The S3 disk-cache fill for a streaming write buffers the complete object.
	// Rejected diagnostics are read only for investigation.
	limited := &io.LimitedReader{R: raw, N: size}
	err = src.fs.Write(ctx, fileservice.IOVector{FilePath: path, Policy: fileservice.SkipAllCache, Entries: []fileservice.IOEntry{{Size: size, ReaderForWrite: limited}}})
	if err == nil && limited.N != 0 {
		return io.ErrUnexpectedEOF
	}
	if !moerr.IsMoErrCode(err, moerr.ErrFileAlreadyExists) {
		return err
	}
	// Concurrent replay and retry after an uncertain commit address the same
	// immutable range. A short or unrelated archive cannot authorize deletion.
	info, err := src.fs.StatFile(ctx, path)
	if err != nil {
		return err
	}
	if info.Size != size {
		return moerr.NewSizeNotMatchNoCtx(path)
	}
	original, err := openCSVRange(ctx, src.fs, src.path, offset, size, fileservice.SkipAllCache)
	if err != nil {
		return err
	}
	defer original.Close()
	archived, err := openCSVRange(ctx, src.fs, path, 0, size, fileservice.SkipAllCache)
	if err != nil {
		return err
	}
	defer archived.Close()
	a, b := sha256.New(), sha256.New()
	if _, err = io.CopyN(a, original, size); err != nil {
		return err
	}
	if _, err = io.CopyN(b, archived, size); err != nil {
		return err
	}
	if !bytes.Equal(a.Sum(nil), b.Sum(nil)) {
		return moerr.NewInternalErrorf(ctx, "statement CSV archive differs from source at byte %d: %s", offset, path)
	}
	return nil
}

// Read one writer-generated CSV record without retaining an unbounded field.
// Quoted newlines and doubled quotes count toward the decoded field length.
// Field boundaries and the identity columns remain part of the original row.
func readLargeStatementRow(r *bufio.Reader, columns []table.Column) ([]string, bool, error) {
	fields := make([]string, 0, len(columns))
	var prefix []byte
	var n int
	quoted, first := false, true
	usable := true
	finish := func() {
		i := len(fields)
		if i >= len(columns) {
			usable = false
		} else {
			v := string(prefix)
			if n > db_holder.StatementInfoTextLimit {
				if isStatementDiagnostic(columns[i].Name) {
					v = renderLargeDiagnostic(columns[i].Name, v, n)
				} else {
					usable = false
				}
			}
			fields = append(fields, v)
		}
		prefix = prefix[:0]
		n = 0
		first = true
	}
	for {
		c, err := r.ReadByte()
		if err != nil && err != io.EOF {
			return nil, false, err
		}
		eof := err == io.EOF
		if !eof && c == '\r' {
			peek, peekErr := r.Peek(1)
			if peekErr != nil && peekErr != io.EOF {
				return nil, false, peekErr
			}
			// encoding/csv drops a final carriage return at EOF.
			if len(peek) == 0 && peekErr == io.EOF {
				eof = true
			}
			if len(peek) > 0 && peek[0] == '\n' {
				_, _ = r.Discard(1)
				c = '\n'
			}
		}
		if !eof && c == '"' {
			if first {
				first = false
				quoted = true
				continue
			}
			if quoted {
				peek, err := r.Peek(1)
				if err != nil && err != io.EOF {
					return nil, false, err
				}
				switch {
				case len(peek) == 0, peek[0] == ',', peek[0] == '\n':
					quoted = false
					continue
				case peek[0] == '\r':
					pair, peekErr := r.Peek(2)
					if peekErr != nil && peekErr != io.EOF {
						return nil, false, peekErr
					}
					if (len(pair) == 2 && pair[1] == '\n') || (len(pair) == 1 && peekErr == io.EOF) {
						quoted = false
						continue
					}
				case peek[0] == '"':
					_, _ = r.Discard(1)
				}
			}
		}
		if eof || (!quoted && (c == ',' || c == '\n')) {
			if eof && quoted {
				usable = false
			}
			finish()
			if eof || c == '\n' {
				break
			}
			continue
		}
		if first {
			if c < 128 && unicode.IsSpace(rune(c)) {
				continue
			}
			if c >= 128 {
				// Match encoding/csv.TrimLeadingSpace for legacy input.
				_ = r.UnreadByte()
				ch, _, err := r.ReadRune()
				if err != nil {
					return nil, false, err
				}
				if unicode.IsSpace(ch) {
					continue
				}
				_ = r.UnreadRune()
				c, _ = r.ReadByte()
			}
		}
		first = false
		// One extra byte signals truncation even if the field ends inside a rune.
		if len(prefix) <= db_holder.StatementInfoTextLimit {
			prefix = append(prefix, c)
		}
		n++
	}
	return fields, usable && len(fields) == len(columns), nil
}
