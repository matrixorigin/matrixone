// Copyright 2026 Matrix Origin
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package fileservice_test

import (
	"context"
	"encoding/csv"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/fileservice"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/external"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	"github.com/stretchr/testify/require"
)

type cosProbeTransport func(*http.Request) (*http.Response, error)

func (f cosProbeTransport) RoundTrip(req *http.Request) (*http.Response, error) { return f(req) }

// cosProbeBody is the body of one ranged COS response; it counts the bytes it sends.
type cosProbeBody struct {
	io.Reader
	sent   *atomic.Int64
	closed atomic.Bool
}

func (b *cosProbeBody) Read(p []byte) (int, error) {
	n, err := b.Reader.Read(p)
	b.sent.Add(int64(n))
	return n, err
}

func (b *cosProbeBody) Close() error { b.closed.Store(true); return nil }

// cosProbeFS checks that every stream of a probe closes its responses and reads none of
// the object's tail past what its caller read and the parts read ahead.
type cosProbeFS struct {
	*fileservice.S3FS
	t       *testing.T
	size    int64
	streams int
	sent    *atomic.Int64
	mu      *sync.Mutex
	bodies  *[]*cosProbeBody
}

func (fs *cosProbeFS) Read(ctx context.Context, vec *fileservice.IOVector) error {
	fs.mu.Lock()
	for _, body := range *fs.bodies {
		require.True(fs.t, body.closed.Load(), "previous probe must close before the next opens")
	}
	fs.mu.Unlock()
	sent := fs.sent.Load()
	if err := fs.S3FS.Read(ctx, vec); err != nil {
		return err
	}
	require.Len(fs.t, vec.Entries, 1)
	fs.streams++
	ptr := vec.Entries[0].ReadCloserForRead
	*ptr = &cosProbeCloser{ReadCloser: *ptr, fs: fs, sent: sent, tail: fs.size - vec.Entries[0].Offset}
	return nil
}

type cosProbeCloser struct {
	io.ReadCloser
	fs         *cosProbeFS
	sent, tail int64
}

func (r *cosProbeCloser) Close() error {
	err := r.ReadCloser.Close()
	r.fs.mu.Lock()
	defer r.fs.mu.Unlock()
	for _, body := range *r.fs.bodies {
		require.True(r.fs.t, body.closed.Load(), "a closed probe leaves no response open")
	}
	require.Less(r.fs.t, r.fs.sent.Load()-r.sent, r.tail, "a probe must not download the tail")
	return err
}

func TestReadFileOffsetCOSCloseDoesNotReadTail(t *testing.T) {
	for _, strict := range []bool{false, true} {
		for _, term := range []string{"\n", "||"} {
			t.Run(fmt.Sprintf("strict=%v/term=%q", strict, term), func(t *testing.T) {
				// Leave more than the parser's 320 KiB read-ahead after every guess.
				// Unique IDs make independent partition parsing detect lost/repeated rows.
				const rows = 12288
				payload := strings.Repeat("x", 120)
				var content strings.Builder
				for i := 0; i < rows; i++ {
					fmt.Fprintf(&content, "%06d,%s%s", i, payload, term)
				}
				data := content.String()
				fileservice.SetStreamPartSizeForTest(t, 16<<10)
				var bodies []*cosProbeBody
				var mu sync.Mutex
				var sent atomic.Int64
				fs := fileservice.NewQCloudFileServiceWithTransportForTest(cosProbeTransport(func(req *http.Request) (*http.Response, error) {
					rang := strings.TrimPrefix(req.Header.Get("Range"), "bytes=")
					start, last, ok := strings.Cut(rang, "-")
					require.True(t, ok)
					offset, err := strconv.Atoi(start)
					require.NoError(t, err)
					end, err := strconv.Atoi(last)
					require.NoError(t, err, "a probe reads bounded parts")
					end = min(end+1, len(data))
					body := &cosProbeBody{Reader: strings.NewReader(data[offset:end]), sent: &sent}
					mu.Lock()
					bodies = append(bodies, body)
					mu.Unlock()
					return &http.Response{StatusCode: http.StatusPartialContent,
						Header: http.Header{"Content-Length": {strconv.Itoa(end - offset)},
							"Content-Range": {fmt.Sprintf("bytes %d-%d/%d", offset, end-1, len(data))}},
						ContentLength: int64(end - offset), Body: body, Request: req}, nil
				}))
				ctx := fileservice.WithSQLFileAccess(t.Context(), "sys", "moadmin")
				t.Cleanup(func() { fs.Close(ctx) })
				probe := &cosProbeFS{S3FS: fs, t: t, size: int64(len(data)), sent: &sent, mu: &mu, bodies: &bodies}
				param := &tree.ExternParam{
					ExParamConst: tree.ExParamConst{Filepath: "etl:/probe.csv", Format: tree.CSV, ScanType: tree.INFILE,
						CompressType: tree.NOCOMPRESS, Tail: &tree.TailParameter{Lines: tree.NewLines("", term)}},
					ExParam: tree.ExParam{Ctx: ctx, FileService: probe, Strict: strict},
				}
				offsets, err := external.ReadFileOffset(param, 4, int64(len(data)), nil)
				require.NoError(t, err)
				rowSize := int64(6 + 1 + len(payload) + len(term))
				var want []int64
				start := int64(0)
				for i := 0; i < 3; i++ {
					next := start + int64(len(data))/4
					if strict {
						next += rowSize // strict probing reads the row starting at guess.
					}
					want = append(want, start, next)
					start = next
				}
				want = append(want, start, -1)
				require.Equal(t, want, offsets)
				require.Equal(t, 3, probe.streams)
				id := 0
				for i := 0; i < len(offsets); i += 2 {
					end := offsets[i+1]
					if end < 0 {
						end = int64(len(data))
					}
					partition := strings.ReplaceAll(data[offsets[i]:end], term, "\n")
					parsed, err := csv.NewReader(strings.NewReader(partition)).ReadAll()
					require.NoError(t, err)
					for _, row := range parsed {
						require.Equal(t, []string{fmt.Sprintf("%06d", id), payload}, row)
						id++
					}
				}
				require.Equal(t, rows, id)
			})
		}
	}
}
