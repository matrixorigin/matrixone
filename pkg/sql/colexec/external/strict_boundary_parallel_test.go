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
	"errors"
	"io"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/config"
	"github.com/matrixorigin/matrixone/pkg/fileservice"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	"github.com/matrixorigin/matrixone/pkg/sql/util/csvparser"
	"github.com/stretchr/testify/require"
)

type strictProofTestRead struct {
	start, size int64
	expected    fileservice.ObjectIdentity
	reader      *strictBoundaryTestReader
}

type strictProofTestFile struct {
	fileservice.ETLFileService
	data      string
	identity  fileservice.ObjectIdentity
	head      func(int) (fileservice.ObjectIdentity, error)
	configure func(context.Context, strictProofTestRead) error

	heads int
	mu    sync.Mutex
	reads []strictProofTestRead
}

func (*strictProofTestFile) SupportsConcurrentIfMatchReads() bool { return true }

func (f *strictProofTestFile) StatFileIdentity(context.Context, string) (fileservice.ObjectIdentity, error) {
	f.heads++
	if f.head != nil {
		return f.head(f.heads)
	}
	return f.identity, nil
}

func (f *strictProofTestFile) OpenReadWithIdentity(ctx context.Context, _ string, start, size int64, expected fileservice.ObjectIdentity) (io.ReadCloser, error) {
	end := int64(len(f.data))
	if size >= 0 {
		end = start + size
	}
	reader := &strictBoundaryTestReader{Reader: strings.NewReader(f.data[start:end]), start: start}
	call := strictProofTestRead{start: start, size: size, expected: expected, reader: reader}
	f.mu.Lock()
	f.reads = append(f.reads, call)
	f.mu.Unlock()
	if expected.ETag != f.identity.ETag || expected.VersionID != "" || expected.Size != f.identity.Size {
		// This client has permission for If-Match on the current object only.
		return reader, moerr.NewInvalidInputNoCtx("expected a current-key If-Match read")
	}
	if f.configure != nil {
		return reader, f.configure(ctx, call)
	}
	return reader, nil
}

func strictProofTestParam(t *testing.T, data string, start int64) (*tree.ExternParam, *strictBoundaryTestFiles, *strictProofTestFile) {
	t.Helper()
	p, ordinary := strictBoundaryParam(t, data)
	p.FileStartOff = start
	p.Tail.Fields = &tree.Fields{Terminated: &tree.Terminated{Value: "|"}}
	fs := &strictProofTestFile{
		ETLFileService: p.FileService.(fileservice.ETLFileService),
		data:           data,
		identity:       fileservice.ObjectIdentity{Size: int64(len(data)), VersionID: "version-1", ETag: `"etag-1"`},
	}
	p.FileService = fs
	return p, ordinary, fs
}

func (f *strictProofTestFile) requireClosed(t *testing.T) {
	t.Helper()
	for _, call := range f.reads {
		require.Equal(t, 1, call.reader.closes, "start=%d size=%d", call.start, call.size)
		require.Empty(t, call.expected.VersionID)
		require.Equal(t, f.identity.ETag, call.expected.ETag)
		require.Equal(t, f.identity.Size, call.expected.Size)
	}
}

const strictProofTestHeader = "\xef\xbb\xbfname|quantity\n"

func strictProofTestCSV() string {
	row := strings.Repeat("x", 252) + "|42\n"
	// Enough input for three requested ranges and two proof workers per cut.
	return strictProofTestHeader + strings.Repeat(row, 6*strictProofMinSegment/len(row)) + "last|42"
}

func allowStrictProofTestWorkers(t *testing.T) {
	t.Helper()
	if procs := runtime.GOMAXPROCS(0); procs < 2 {
		runtime.GOMAXPROCS(2)
		t.Cleanup(func() { runtime.GOMAXPROCS(procs) })
	}
}

func TestStrictParallelProofRanges(t *testing.T) {
	allowStrictProofTestWorkers(t)
	data := strictProofTestCSV()
	const start = int64(len(strictProofTestHeader))
	// The first window's LF is inside a quoted value in the second sample.
	at := int(start) + strictProofMinSegment
	quoted := `"` + strings.Repeat("a", 254) + "\n" + strings.Repeat("b", 251) + `"|42` + "\n"
	for _, tc := range []struct {
		name, data string
		fallback   bool
	}{
		{name: "proofs overlap", data: data},
		{name: "multiline record crosses speculative cut", data: data[:at] + quoted + data[at+len(quoted):], fallback: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p, ordinary, fs := strictProofTestParam(t, tc.data, start)
			size, cols := int64(len(tc.data)), strictTextCols(2)
			baseline := *p
			baseline.FileService = fs.ETLFileService
			want, err := ReadFileOffset(&baseline, 3, size, cols)
			require.NoError(t, err)
			require.Len(t, want, 6)
			baselineStarts := strictBoundaryStarts(ordinary)
			ordinary.stages = nil

			// Require both first-cut proof streams to enter Read before either
			// can finish. Window, suffix, and IGNORE reads do not participate.
			var entered atomic.Int32
			both := make(chan struct{})
			fs.configure = func(ctx context.Context, call strictProofTestRead) error {
				if tc.fallback || call.size <= strictProbeBufferSize || call.start < start || call.start >= want[1] {
					return nil
				}
				original := call.reader.Reader
				call.reader.Reader = boundaryReadFunc(func(buf []byte) (int, error) {
					if entered.Add(1) == 2 {
						close(both)
					}
					select {
					case <-both:
						call.reader.Reader = original
						return original.Read(buf)
					case <-ctx.Done():
						return 0, ctx.Err()
					}
				})
				return nil
			}
			ctx, cancel := context.WithTimeout(p.Ctx, 10*time.Second)
			defer cancel()
			p.Ctx = ctx
			got, err := ReadFileOffset(p, 3, size, cols)
			require.NoError(t, err)
			require.Equal(t, want, got)
			requireStrictRangesEqual(t, p, tc.data, got)
			require.Empty(t, ordinary.stages)
			require.Equal(t, 2, fs.heads)
			fs.requireClosed(t)

			var unbounded []int64
			var windows int
			for _, call := range fs.reads {
				if call.size == -1 {
					unbounded = append(unbounded, call.start)
				}
				if call.size == strictProbeBufferSize {
					windows++
				}
			}
			if tc.fallback {
				require.Equal(t, baselineStarts, unbounded)
				require.Equal(t, 1, windows, "failed proof disables later attempts")
			} else {
				require.EqualValues(t, 2, entered.Load())
				require.Equal(t, []int64{baselineStarts[0], baselineStarts[2]}, unbounded)
				require.Equal(t, 2, windows)
			}
		})
	}
}

func TestStrictParallelProofBinding(t *testing.T) {
	allowStrictProofTestWorkers(t)
	data := strictProofTestCSV()
	const start = int64(len(strictProofTestHeader))
	size, cols := int64(len(data)), strictTextCols(2)
	baseline, baselineFS, baselineProof := strictProofTestParam(t, data, start)
	baseline.FileService = baselineProof.ETLFileService
	want, err := ReadFileOffset(baseline, 3, size, cols)
	require.NoError(t, err)
	baselineStarts := strictBoundaryStarts(baselineFS)
	fault := errors.New("storage transient")

	for _, tc := range []struct {
		name                 string
		initialHead, endHead func(fileservice.ObjectIdentity) (fileservice.ObjectIdentity, error)
		configure            func(strictProofTestRead) error
		wantErr              error
		wantOrdinary         bool
		wantReplay           bool
		wantHeads            int
	}{
		{
			name: "final HEAD compares the version despite the same ETag",
			endHead: func(i fileservice.ObjectIdentity) (fileservice.ObjectIdentity, error) {
				i.VersionID = "version-2"
				return i, nil
			},
			wantErr: fileservice.ErrObjectChanged, wantHeads: 2,
		},
		{
			name: "final HEAD transient restarts the whole file",
			endHead: func(i fileservice.ObjectIdentity) (fileservice.ObjectIdentity, error) {
				return i, fault
			},
			wantOrdinary: true, wantHeads: 2,
		},
		{
			name: "a VersionID alone does not authorize a version GET",
			initialHead: func(i fileservice.ObjectIdentity) (fileservice.ObjectIdentity, error) {
				i.ETag = ""
				return i, nil
			},
			wantOrdinary: true, wantHeads: 1,
		},
		{
			name: "capability lost on a later suffix restarts the whole file",
			configure: func(call strictProofTestRead) error {
				if call.start == baselineStarts[2] {
					return moerr.NewNotSupportedNoCtx("current-object conditional read")
				}
				return nil
			},
			wantOrdinary: true, wantHeads: 1,
		},
		{
			name: "capability lost during a parallel proof restarts the whole file",
			configure: func(call strictProofTestRead) error {
				if call.size > strictProbeBufferSize && call.start >= start {
					return moerr.NewNotSupportedNoCtx("current-object conditional read")
				}
				return nil
			},
			wantOrdinary: true, wantHeads: 1,
		},
		{
			name: "window returns both a body and a transient open error",
			configure: func(call strictProofTestRead) error {
				if call.size == strictProbeBufferSize {
					return fault
				}
				return nil
			},
			wantReplay: true, wantHeads: 2,
		},
		{
			name: "a short proof body falls back",
			configure: func(call strictProofTestRead) error {
				if call.size > strictProbeBufferSize && call.start == start {
					call.reader.Reader = strings.NewReader("partial|42")
				}
				return nil
			},
			wantReplay: true, wantHeads: 2,
		},
		{
			name: "observed generation error from Close forbids a fallback",
			configure: func(call strictProofTestRead) error {
				if call.size == strictProbeBufferSize {
					call.reader.closeErr = fileservice.ErrObjectChanged
					return fault
				}
				return nil
			},
			wantErr: fileservice.ErrObjectChanged, wantHeads: 1,
		},
		{
			name: "generation error accompanying a full window is retained",
			configure: func(call strictProofTestRead) error {
				if call.size == strictProbeBufferSize {
					original := call.reader.Reader
					call.reader.Reader = boundaryReadFunc(func(buf []byte) (int, error) {
						n, _ := original.Read(buf)
						return n, errors.Join(fileservice.ErrObjectChanged, io.ErrUnexpectedEOF)
					})
				}
				return nil
			},
			wantErr: fileservice.ErrObjectChanged, wantHeads: 1,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p, ordinary, fs := strictProofTestParam(t, data, start)
			fs.head = func(n int) (fileservice.ObjectIdentity, error) {
				if n == 1 && tc.initialHead != nil {
					return tc.initialHead(fs.identity)
				}
				if n == 2 && tc.endHead != nil {
					return tc.endHead(fs.identity)
				}
				return fs.identity, nil
			}
			if tc.configure != nil {
				fs.configure = func(_ context.Context, call strictProofTestRead) error { return tc.configure(call) }
			}
			got, err := ReadFileOffset(p, 3, size, cols)
			if tc.wantErr != nil {
				require.ErrorIs(t, err, tc.wantErr)
				require.Nil(t, got)
			} else {
				require.NoError(t, err)
				require.Equal(t, want, got)
			}
			require.Equal(t, tc.wantHeads, fs.heads)
			fs.requireClosed(t)
			if tc.wantOrdinary {
				require.Equal(t, baselineStarts, strictBoundaryStarts(ordinary))
			} else {
				require.Empty(t, ordinary.stages)
			}
			if tc.initialHead != nil {
				require.Empty(t, fs.reads)
			}
			if tc.wantReplay {
				var unbounded []int64
				for _, call := range fs.reads {
					if call.size == -1 {
						unbounded = append(unbounded, call.start)
					}
				}
				require.Equal(t, baselineStarts, unbounded)
			}
		})
	}
}

func TestStrictParallelProofCancellation(t *testing.T) {
	allowStrictProofTestWorkers(t)
	data := strictProofTestCSV()
	const start = int64(len(strictProofTestHeader))
	p, ordinary, fs := strictProofTestParam(t, data, start)
	ctx, cancel := context.WithTimeout(p.Ctx, 10*time.Second)
	defer cancel()
	p.Ctx = ctx

	// Both conditional readers must be inside Read when cancellation arrives.
	var entered, exited atomic.Int32
	fs.configure = func(ctx context.Context, call strictProofTestRead) error {
		if call.size > strictProbeBufferSize && call.start >= start {
			call.reader.Reader = boundaryReadFunc(func([]byte) (int, error) {
				if entered.Add(1) == 2 {
					cancel()
				}
				<-ctx.Done()
				exited.Add(1)
				return 0, ctx.Err()
			})
		}
		return nil
	}
	got, err := ReadFileOffset(p, 3, int64(len(data)), strictTextCols(2))
	require.ErrorIs(t, err, context.Canceled)
	require.Nil(t, got)
	require.EqualValues(t, 2, entered.Load())
	require.EqualValues(t, 2, exited.Load())
	require.Equal(t, 1, fs.heads)
	require.Empty(t, ordinary.stages)
	fs.requireClosed(t)
}

func TestStrictParallelProofBudget(t *testing.T) {
	allowStrictProofTestWorkers(t)
	oldLimit := config.LargestEntryLimit
	config.LargestEntryLimit = 8
	t.Cleanup(func() { config.LargestEntryLimit = oldLimit })

	// Splitting at the midpoint resets the parser's block alignment. With
	// these blank lines, the last edge would fit even though the old verifier
	// cannot reach the candidate inside the remaining physical read budget.
	guess := 27*strictProbeBlockSize*csvparser.BufferSizeScale + 40000
	const tail = 180000
	data := strings.Repeat("x\n", int(guess/2)) + strings.Repeat("\n", tail-2) + "x\n" +
		strings.Repeat("x\n", int((guess-tail)/2))
	p, ordinary, fs := strictProofTestParam(t, data, 0)
	got, err := ReadFileOffset(p, 2, int64(len(data)), strictTextCols(1))
	require.NoError(t, err)
	require.Equal(t, []int64{0, -1}, got)
	require.Equal(t, 2, fs.heads)
	require.Empty(t, ordinary.stages)
	require.Len(t, fs.reads, 2)
	require.Equal(t, guess, fs.reads[0].start)
	require.Zero(t, fs.reads[1].start)
	for _, call := range fs.reads {
		require.EqualValues(t, -1, call.size)
	}
	fs.requireClosed(t)

	target := guess + tail
	h := strictProofLookahead()
	attempt := strictProbeAttempt{remaining: tail + h}
	require.False(t, strictProofFits(guess, target, target+h+1, attempt))
	attempt.remaining++
	require.True(t, strictProofFits(guess, target, target+h+1, attempt))
	require.False(t, strictProofFits(guess, target, target+h, attempt))
	attempt.calls = strictProbeMaxRecords
	require.False(t, strictProofFits(guess, target, target+h+1, attempt))
}
