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
	"bufio"
	"bytes"
	"context"
	"errors"
	"io"
	"reflect"
	"runtime"
	"slices"
	"sync"

	"github.com/gogo/protobuf/proto"
	"github.com/spkg/bom"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/fileservice"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	plan2 "github.com/matrixorigin/matrixone/pkg/sql/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/util/csvparser"
)

const (
	strictProofWorkers    = 4
	strictProofMinSegment = 1 << 20
	strictProofStartLimit = 1 << 20
)

var errStrictConditionalUnsupported = moerr.NewNotSupported(moerr.NoReportContext(), "strict CSV conditional read")

type strictConditionalFile interface {
	fileservice.ObjectIdentityFileService
	SupportsConcurrentIfMatchReads() bool
}

// strictOffsetSource owns the file-wide read mode. The identity from HEAD is
// kept intact for final validation. Only GET uses the current object's ETag.
type strictOffsetSource struct {
	fs       fileservice.ETLFileService
	path     string
	bound    strictConditionalFile
	identity fileservice.ObjectIdentity
	workers  int
	config   csvparser.CSVConfig
}

// StrictCSVRangeProof describes a complete set of cuts verified on a bound
// object. It holds no readers or file service. The caller binds it to the
// original source options (including NULLIF) and the same statement.
type StrictCSVRangeProof struct {
	path        string
	identity    fileservice.ObjectIdentity
	start       int64
	readers     int
	workers     int
	config      csvparser.CSVConfig
	recordLimit int64
	cols        []*plan.ColDef
	offsets     []int64
}

func newStrictCSVRangeProof(s strictOffsetSource, param *tree.ExternParam, readers int, cols []*plan.ColDef, offsets []int64) *StrictCSVRangeProof {
	return &StrictCSVRangeProof{
		path: s.path, identity: s.identity, start: param.FileStartOff,
		readers: readers, workers: s.workers, config: s.config, recordLimit: param.CSVRecordLimit,
		cols: plan2.DeepCopyColDefList(cols), offsets: slices.Clone(offsets),
	}
}

func (p *StrictCSVRangeProof) matches(s strictOffsetSource, param *tree.ExternParam, readers int, cols []*plan.ColDef) bool {
	return p != nil && p.path == s.path && p.start == param.FileStartOff &&
		p.readers == readers && p.workers == s.workers && p.recordLimit == param.CSVRecordLimit &&
		p.identity.Size == s.identity.Size && p.identity.ETag == s.identity.ETag &&
		p.identity.VersionID == s.identity.VersionID && reflect.DeepEqual(p.config, s.config) &&
		slices.EqualFunc(p.cols, cols, func(a, b *plan.ColDef) bool { return proto.Equal(a, b) })
}

func (s *strictOffsetSource) bind(ctx context.Context, param *tree.ExternParam, readers int, size int64) error {
	start := param.FileStartOff
	if !param.Strict || param.Format != tree.CSV || readers < 2 || start < 0 || start >= size ||
		start >= strictProofStartLimit || param.Tail == nil || param.Tail.IgnoredLines != 0 {
		return nil
	}
	batchSize := (size - start) / int64(readers)
	workers := min(strictProofWorkers, readers, runtime.GOMAXPROCS(0), int(min(batchSize/strictProofMinSegment, strictProofWorkers)))
	if workers < 2 {
		return nil
	}
	fs, ok := s.fs.(strictConditionalFile)
	if !ok || !fs.SupportsConcurrentIfMatchReads() {
		return nil
	}
	cfg := strictCSVConfig(param)
	if _, ok := strictProbeInputLimit(&cfg, csvparser.BufferSizeScale); !ok {
		return nil
	}
	// This parser is only used to check the dialect. It never reads input.
	parser, err := csvparser.NewCSVParser(&cfg, nil, 0, false)
	if err != nil || !parser.SupportsBoundaryScan() {
		return nil
	}
	identity, err := fs.StatFileIdentity(ctx, s.path)
	if ctxErr := ctx.Err(); ctxErr != nil {
		return ctxErr
	}
	if errors.Is(err, fileservice.ErrObjectChanged) {
		return err
	}
	if err != nil || identity.Validate() != nil {
		return nil
	}
	if identity.Size != size {
		return fileservice.ErrObjectChanged
	}
	if identity.ETag == "" {
		// HEAD does not establish permission to GET a specific VersionID.
		return nil
	}

	fixed := *s
	fixed.bound, fixed.identity, fixed.workers, fixed.config = fs, identity, workers, cfg
	if start != 0 {
		result := fixed.scan(ctx, 0, strictProofStartLimit, func(r io.Reader) error {
			return verifyStrictStart(ctx, &cfg, r, start)
		})
		if err := ctx.Err(); err != nil {
			return err
		}
		if err := result.objectChanged(); err != nil {
			return err
		}
		if result.failed() {
			return nil
		}
	}
	*s = fixed
	return nil
}

func verifyStrictStart(ctx context.Context, cfg *csvparser.CSVConfig, r io.Reader, start int64) error {
	cfg.Context = ctx
	parser, err := csvparser.NewCSVParser(cfg, bufio.NewReaderSize(r, strictProbeBufferSize), strictProbeBlockSize, false)
	if err != nil {
		return err
	}
	// IGNORE has already supplied a byte offset. Use the same grammar and BOM
	// behavior from zero to check that this version has a record end there.
	for parser.Pos() < start {
		if err := parser.ScanRecord(); err != nil {
			return err
		}
	}
	if parser.Pos() != start {
		return errStrictBoundaryUnverified
	}
	return nil
}

func (s strictOffsetSource) checkCurrent(ctx context.Context) (currentObject, sameVersion bool, err error) {
	current, err := s.bound.StatFileIdentity(ctx, s.path)
	if ctxErr := ctx.Err(); ctxErr != nil {
		return false, false, ctxErr
	}
	switch {
	case errors.Is(err, fileservice.ErrObjectChanged):
		return false, false, err
	case strictPlanningErrorCode(err, moerr.ErrFileNotFound):
		return false, false, fileservice.ErrObjectChanged
	case err != nil:
		return false, false, nil
	}

	expected := s.identity
	if expected.Size != current.Size || expected.ETag != current.ETag ||
		(expected.VersionID != "" && expected.VersionID != current.VersionID) {
		return false, false, fileservice.ErrObjectChanged
	}
	return true, expected.VersionID == current.VersionID, nil
}

type strictPlanningReadResult struct {
	openErr, readErr, scanErr, closeErr error
}

func strictPlanningErrorCode(err error, code uint16) bool {
	var cause *moerr.Error
	return errors.As(err, &cause) && moerr.IsMoErrCode(cause, code)
}

func (r strictPlanningReadResult) objectChanged() error {
	for _, err := range [...]error{r.openErr, r.readErr, r.scanErr, r.closeErr} {
		if changed := strictPlanningObjectChange(err); changed != nil {
			return changed
		}
	}
	return nil
}

func strictPlanningObjectChange(err error) error {
	if errors.Is(err, fileservice.ErrObjectChanged) {
		return err
	}
	if strictPlanningErrorCode(err, moerr.ErrFileNotFound) {
		return fileservice.ErrObjectChanged
	}
	return nil
}

func (r strictPlanningReadResult) unsupported() bool {
	return strictPlanningErrorCode(r.openErr, moerr.ErrNotSupported)
}

func (r strictPlanningReadResult) failed() bool {
	return r.openErr != nil || r.readErr != nil || r.scanErr != nil || r.closeErr != nil
}

func (r strictPlanningReadResult) planningError(ctx context.Context, conditional bool) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if conditional {
		if err := r.objectChanged(); err != nil {
			return err
		}
		if r.unsupported() {
			return errStrictConditionalUnsupported
		}
	}
	if r.openErr != nil {
		return r.openErr
	}
	if errors.Is(r.scanErr, context.Canceled) || errors.Is(r.scanErr, context.DeadlineExceeded) {
		return r.scanErr
	}
	return r.closeErr
}

// scan keeps the open, consumption (including retries) and close of a single
// stream in one goroutine. Callers decide whether failures can be retried.
func (s strictOffsetSource) scan(ctx context.Context, start, end int64, scan func(io.Reader) error) (result strictPlanningReadResult) {
	if result.openErr = ctx.Err(); result.openErr != nil {
		return result
	}
	var body io.ReadCloser
	if s.bound == nil {
		vec := fileservice.IOVector{
			FilePath: s.path,
			Policy:   fileservice.SkipAllCache,
			Entries:  []fileservice.IOEntry{{Offset: start, Size: -1, ReadCloserForRead: &body}},
		}
		result.openErr = s.fs.Read(ctx, &vec)
	} else {
		size := int64(-1)
		if end >= 0 {
			size = end - start
		}
		expected := s.identity
		expected.VersionID = ""
		body, result.openErr = s.bound.OpenReadWithIdentity(ctx, s.path, start, size, expected)
	}
	if body == nil {
		if result.openErr == nil {
			result.openErr = io.ErrUnexpectedEOF
		}
		return result
	}
	if result.openErr == nil {
		if s.bound == nil {
			result.scanErr = scan(body)
		} else {
			in := strictPlanningInput{Reader: body, bounded: end >= 0, remaining: end - start}
			result.scanErr = scan(&in)
			result.readErr = in.readErr
		}
	}
	result.closeErr = body.Close()
	return result
}

type strictPlanningInput struct {
	io.Reader
	bounded   bool
	remaining int64
	readErr   error
}

func (r *strictPlanningInput) Read(p []byte) (int, error) {
	if r.bounded {
		if r.remaining == 0 {
			return 0, errStrictBoundaryUnverified
		}
		if r.remaining < int64(len(p)) {
			p = p[:int(r.remaining)]
		}
	}
	n, err := r.Reader.Read(p)
	if r.bounded {
		r.remaining -= int64(n)
	}
	// io.ReadFull can hide an error accompanying the last bytes it needs.
	shortEOF := r.bounded && r.remaining != 0 && err == io.EOF
	if (shortEOF || (err != nil && err != io.EOF)) && (r.readErr == nil || strictPlanningObjectChange(err) != nil) {
		r.readErr = err
	}
	if r.bounded {
		if shortEOF || errors.Is(err, io.ErrUnexpectedEOF) {
			// The parser treats EOF and ErrUnexpectedEOF as true file endings.
			return n, errStrictBoundaryUnverified
		}
		if err == io.EOF {
			return n, nil
		}
	}
	return n, err
}

// strictProofFits leaves sufficient budget for the original verifier's block
// alignment as well as that of the final proof edge. Its caller has already
// checked start <= guess < target < size, with a positive framing prefix.
func strictProofFits(guess, target, size int64, attempt strictProbeAttempt) bool {
	lookahead := strictProofLookahead()
	return attempt.calls < strictProbeMaxRecords &&
		attempt.remaining > lookahead &&
		target-guess < attempt.remaining-lookahead &&
		size-target > lookahead
}

// The probe limit has already checked the block size and multiplication.
func strictProofLookahead() int64 {
	return 2*(strictProbeBlockSize*csvparser.BufferSizeScale+strictProbeBufferSize) + 3
}

func (s strictOffsetSource) prove(ctx context.Context, param *tree.ExternParam, cfg csvparser.CSVConfig, start, guess, target int64, attempt strictProbeAttempt) (bool, error) {
	lookahead := strictProofLookahead()
	var cuts [strictProofWorkers + 1]int64
	cuts[0], cuts[s.workers] = start, target
	segment := (guess - start) / int64(s.workers)
	ok, err := runStrictProofStage(ctx, s.workers-1, func(ctx context.Context, i int) strictPlanningReadResult {
		at := start + int64(i+1)*segment
		end := at + min(strictProbeBufferSize, guess-at)
		return s.scan(ctx, at, end, func(r io.Reader) error {
			var window [strictProbeBufferSize]byte
			part := window[:int(end-at)]
			if _, err := io.ReadFull(r, part); err != nil {
				return err
			}
			newline := bytes.IndexByte(part, '\n')
			if newline < 0 {
				return errStrictBoundaryUnverified
			}
			cuts[i+1] = at + int64(newline) + 1
			return nil
		})
	})
	if !ok {
		return false, err
	}
	for i := 1; i < s.workers; i++ {
		if cuts[i]-cuts[i-1] <= 1 || cuts[i] >= guess {
			return false, nil
		}
	}

	// Each edge is conditional on a clean restart at its left endpoint. Join
	// all proofs before inferring the final boundary from the trusted start.
	return runStrictProofStage(ctx, s.workers, func(ctx context.Context, i int) strictPlanningReadResult {
		left, right := cuts[i], cuts[i+1]
		framingPrefix := right - left - 1
		budget := strictProbeAttempt{remaining: lookahead + 1}
		if i == s.workers-1 {
			framingPrefix = guess - left
			budget = attempt
		}
		p, config := *param, cfg
		p.Ctx, config.Context = ctx, ctx
		return s.scan(ctx, left, right+lookahead, func(r io.Reader) error {
			return verifyStrictTarget(&p, &config, r, right-left, framingPrefix, &budget)
		})
	})
}

func runStrictProofStage(ctx context.Context, workers int, run func(context.Context, int) strictPlanningReadResult) (bool, error) {
	stage, cancel := context.WithCancel(ctx)
	defer cancel()
	var results [strictProofWorkers]strictPlanningReadResult
	var group sync.WaitGroup
	for i := range workers {
		group.Go(func() {
			results[i] = run(stage, i)
			if results[i].failed() {
				cancel()
			}
		})
	}
	group.Wait()
	if err := ctx.Err(); err != nil {
		return false, err
	}
	for _, result := range results[:workers] {
		if err := result.objectChanged(); err != nil {
			return false, err
		}
	}

	// A missing conditional capability discards the whole binding. Other
	// failures only discard this speculative proof, after all streams close.
	ok := true
	for _, result := range results[:workers] {
		if result.unsupported() {
			return false, errStrictConditionalUnsupported
		}
		ok = ok && !result.failed()
	}
	return ok, nil
}

// proveWindow is only used for the dialect admitted by bind, with the record
// limit carried to every LOAD reader. An unescaped LF can be data only in a
// quoted field. If no quote could open in the preceding limit+1 bytes, such
// a field would already exceed the raw record limit in the LEFT range. Its
// reader must fail before reaching the cut, even for malformed input. Doubled
// quotes and escapes are charged at their raw size by the execution parser.
//
// Each worker reads one extra byte on the left to recognize openers across
// seams. The caller leaves at least two record limits before the cut and
// strictProofFits reserves the restart prefix after it.
func (s strictOffsetSource) proveWindow(ctx context.Context, target int64) (bool, error) {
	width := s.config.MaxRecordSize + 1
	start := target - 1 - width
	stride := width / int64(s.workers)
	return runStrictProofStage(ctx, s.workers, func(ctx context.Context, i int) strictPlanningReadResult {
		left := start + int64(i)*stride
		right := left + stride
		last := i == s.workers-1
		if last {
			right = target + 3
		}
		return s.scan(ctx, left-1, right, func(r io.Reader) error {
			return checkStrictWindow(ctx, r, s.config.FieldsTerminatedBy[0], right-left, last)
		})
	})
}

func checkStrictWindow(ctx context.Context, r io.Reader, sep byte, size int64, last bool) error {
	var buf [64*1024 + 1]byte
	if _, err := io.ReadFull(r, buf[:1]); err != nil {
		return err
	}
	if last {
		size -= 4 // LF and the three bytes checked by bom.Clean
	}
	for size > 0 {
		if err := ctx.Err(); err != nil {
			return err
		}
		n := min(size, int64(len(buf)-1))
		if _, err := io.ReadFull(r, buf[1:n+1]); err != nil {
			return err
		}
		// With UnescapedQuote, mid-field quotes (e.g. JSON) are literal.
		// Only field/record starts can open a quoted field. Counting even
		// escaped separators as possible starts is conservative.
		for part := buf[:n+1]; len(part) > 1; {
			at := bytes.IndexByte(part[1:], '"')
			if at < 0 {
				break
			}
			if part[at] == sep || part[at] == '\n' || part[at] == '\r' {
				return errStrictBoundaryUnverified
			}
			part = part[at+1:]
		}
		buf[0] = buf[n]
		size -= n
	}
	if last {
		if _, err := io.ReadFull(r, buf[1:5]); err != nil {
			return err
		}
		if buf[0] == '\\' || buf[0] == '\r' || buf[0] == '\n' || buf[1] != '\n' || len(bom.Clean(buf[2:5])) != 3 {
			return errStrictBoundaryUnverified
		}
	}
	return nil
}
