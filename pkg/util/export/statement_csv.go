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
	"os"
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
//
// Storage slots are bounded until a stream closes, so recovery holds at most
// one storage resource at a time: the superseded reader is released first, and
// the scan, archive and continuation streams never overlap.
func (s *ContentReader) recoverStatementRecord(start int64) ([]string, error) {
	src := s.statement
	s.releaseInput()
	raw, err := openCSVRange(s.ctx, src.fs, src.path, start, -1, fileservice.SkipAllCache)
	if err != nil {
		return nil, s.fail(err)
	}
	input := &recordInput{ctx: s.ctx, raw: raw, offset: start, remaining: -1}
	buf := bufio.NewReader(input)
	fields, usable, scanErr := readLargeStatementRow(buf, src.columns)
	end := input.offset - int64(buf.Buffered())
	_ = raw.Close()
	if scanErr != nil {
		return nil, s.fail(errors.Join(moerr.NewInternalErrorf(s.ctx, "reading statement CSV at byte %d", start), scanErr))
	}
	if end <= start {
		return nil, s.fail(io.ErrUnexpectedEOF)
	}
	if err = src.preserve(s.ctx, start, end, usable); err != nil {
		return nil, s.fail(err)
	}
	if err = s.reopenAt(end); err != nil {
		return nil, s.fail(err)
	}
	if !usable {
		if !src.started && len(fields) > 0 {
			src.firstArchivedID = fields[0]
		}
		src.started = true
		return nil, errArchivedStatementRow
	}
	return fields, nil
}

// preserveDecoded archives a record the decoder already returned. The decoded
// row stays valid; the input is reopened after the record.
func (s *ContentReader) preserveDecoded(start, end int64) error {
	s.releaseInput()
	if err := s.statement.preserve(s.ctx, start, end, true); err != nil {
		return s.fail(err)
	}
	if err := s.reopenAt(end); err != nil {
		return s.fail(err)
	}
	return nil
}

// releaseInput closes the current object stream before recovery acquires
// another storage resource.
func (s *ContentReader) releaseInput() {
	if s.raw != nil {
		_ = s.raw.Close()
		s.raw = nil
	}
}

// reopenAt continues normal decoding at offset, the end of the last record.
func (s *ContentReader) reopenAt(offset int64) error {
	raw, err := openCSVRange(s.ctx, s.statement.fs, s.statement.path, offset, -1, 0)
	if moerr.IsMoErrCode(err, moerr.ErrEmptyRange) {
		raw, err = io.NopCloser(bytes.NewReader(nil)), nil
	}
	if err != nil {
		return err
	}
	s.raw = raw
	s.input = &recordInput{ctx: s.ctx, raw: raw, offset: offset, remaining: -1}
	s.buffer = bufio.NewReader(s.input)
	s.reader = newETLCSVDecoder(s.buffer)
	return nil
}

// fail makes a recovery error sticky. The input was released, so buffered
// bytes from the superseded stream must not be decoded.
func (s *ContentReader) fail(err error) error {
	s.failed = err
	return err
}

func (src *statementCSVRecovery) preserve(ctx context.Context, start, end int64, renderable bool) error {
	dst := fmt.Sprintf("%s.%d-%d.rejected", src.path, start, end)
	if err := src.archive(ctx, dst, start, end-start); err != nil {
		return err
	}
	logutil.Warn("preserved oversized statement CSV record", zap.String("path", src.path), zap.String("archive", dst), zap.Int64("offset", start), zap.Int64("bytes", end-start), zap.Bool("row_renderable", renderable))
	return nil
}

// archive copies the source range through a local staging file, so the source
// read and the archive write never hold storage resources at the same time.
// The S3 disk-cache fill for a streaming write would buffer the whole object,
// and rejected diagnostics are read only for investigation.
func (src *statementCSVRecovery) archive(ctx context.Context, path string, offset, size int64) error {
	staged, sum, err := src.stage(ctx, offset, size)
	if err != nil {
		return err
	}
	defer func() {
		_ = staged.Close()
		_ = os.Remove(staged.Name())
	}()
	err = src.fs.Write(ctx, fileservice.IOVector{FilePath: path, Policy: fileservice.SkipAllCache, Entries: []fileservice.IOEntry{{Size: size, ReaderForWrite: io.NewSectionReader(staged, 0, size)}}})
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
	archived, err := openCSVRange(ctx, src.fs, path, 0, size, fileservice.SkipAllCache)
	if err != nil {
		return err
	}
	h := sha256.New()
	_, err = io.CopyN(h, archived, size)
	_ = archived.Close()
	if err != nil {
		return err
	}
	if !bytes.Equal(sum, h.Sum(nil)) {
		return moerr.NewInternalErrorf(ctx, "statement CSV archive differs from source at byte %d: %s", offset, path)
	}
	return nil
}

// stage copies the source range to a local temporary file and returns its
// digest. The source stream is closed before stage returns.
func (src *statementCSVRecovery) stage(ctx context.Context, offset, size int64) (*os.File, []byte, error) {
	raw, err := openCSVRange(ctx, src.fs, src.path, offset, size, fileservice.SkipAllCache)
	if err != nil {
		return nil, nil, err
	}
	defer raw.Close()
	f, err := os.CreateTemp("", "mo-statement-csv-*.rejected")
	if err != nil {
		return nil, nil, err
	}
	h := sha256.New()
	n, err := io.Copy(io.MultiWriter(f, h), io.LimitReader(raw, size))
	if err == nil && n != size {
		err = io.ErrUnexpectedEOF
	}
	if err != nil {
		_ = f.Close()
		_ = os.Remove(f.Name())
		return nil, nil, err
	}
	return f, h.Sum(nil), nil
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
