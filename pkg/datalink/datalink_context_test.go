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

package datalink

import (
	"archive/zip"
	"context"
	"fmt"
	"io"
	"net"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/datalink/pdf"
	"github.com/matrixorigin/matrixone/pkg/fileservice"
	"github.com/matrixorigin/matrixone/pkg/fileservice/fscache"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
	"github.com/stretchr/testify/require"
)

type blockedReadService struct {
	fileservice.ETLFileService
	name string
	open func(context.Context, *fileservice.IOVector) error
}

type countedReadData struct {
	fscache.Data
	releases int
}

func TestDatalinkReadRangeAtEOF(t *testing.T) {
	file := filepath.Join(t.TempDir(), "input")
	require.NoError(t, os.WriteFile(file, []byte("abcd"), 0600))
	proc := readTestProcess(t.Context(), nil)
	for _, tc := range []struct {
		name         string
		offset, size int64
		want         string
		emptyRange   bool
	}{
		{"within", 1, 2, "bc", false},
		{"cross EOF", 1, 8, "bcd", false},
		{"at EOF", 4, 8, "", false},
		{"past EOF", 10, 8, "", false},
		{"unbounded at EOF", 4, -1, "", false},
		{"zero size", 0, 0, "", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dl, err := NewDatalink(fmt.Sprintf("file://%s?offset=%d&size=%d", file, tc.offset, tc.size), proc)
			require.NoError(t, err)
			got, err := dl.GetBytes(proc)
			if tc.emptyRange {
				require.True(t, moerr.IsMoErrCode(err, moerr.ErrEmptyRange), "%v", err)
				return
			}
			require.NoError(t, err)
			require.Equal(t, tc.want, string(got))
		})
	}
}

func (c *countedReadData) Release() { c.releases++ }

func TestDatalinkReaderOwnsCacheEntryUntilClose(t *testing.T) {
	for _, openErr := range []error{nil, io.ErrUnexpectedEOF} {
		data := new(countedReadData)
		fs := &blockedReadService{open: func(_ context.Context, v *fileservice.IOVector) error {
			v.Entries[0].CachedData = data
			*v.Entries[0].ReadCloserForRead = io.NopCloser(strings.NewReader("cached"))
			return openErr
		}}
		r, err := (Datalink{MoPath: "shared:object", Size: 6}).NewReadCloser(readTestProcess(t.Context(), fs))
		if openErr != nil {
			require.ErrorIs(t, err, openErr)
		} else {
			require.NoError(t, err)
			require.Zero(t, data.releases)
			require.NoError(t, r.Close())
			require.NoError(t, r.Close())
		}
		require.Equal(t, 1, data.releases)
	}
}

func TestPlainTextReturnsWhilePDFExtractionIsBlocked(t *testing.T) {
	dir := t.TempDir()
	started, release, done := filepath.Join(dir, "started"), filepath.Join(dir, "release"), filepath.Join(dir, "done")
	script := "#!/bin/sh\n: > \"$MO_PDF_TEST_STARTED\"\nwhile [ ! -f \"$MO_PDF_TEST_RELEASE\" ]; do /bin/sleep 0.05; done\n: > \"$MO_PDF_TEST_DONE\"\n"
	require.NoError(t, os.WriteFile(filepath.Join(dir, "pdftotext"), []byte(script), 0700))
	t.Setenv("PATH", dir+string(os.PathListSeparator)+os.Getenv("PATH"))
	t.Setenv("MO_PDF_TEST_STARTED", started)
	t.Setenv("MO_PDF_TEST_RELEASE", release)
	t.Setenv("MO_PDF_TEST_DONE", done)
	old := pdf.PDFTOTEXT_EXISTS
	pdf.PDFTOTEXT_EXISTS = true
	t.Cleanup(func() {
		_ = os.WriteFile(release, nil, 0600)
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		// Join the converter before restoring its process-wide test setting.
		n := int64(perProviderReads)
		require.NoError(t, documentSlots.Acquire(ctx, n))
		defer documentSlots.Release(n)
		pdf.PDFTOTEXT_EXISTS = old
	})
	file := filepath.Join(dir, "test.pdf")
	require.NoError(t, os.WriteFile(file, []byte("pdf"), 0600))
	proc := testutil.NewProc(t)
	proc.Base.SessionInfo.Account, proc.Base.SessionInfo.Role = "sys", "moadmin"
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	proc.Ctx = process.WithStatementTimeout(ctx, process.StatementTimeoutExecution)
	dl, err := NewDatalink("file://"+file, proc)
	require.NoError(t, err)
	result := make(chan error, 1)
	go func() { _, err := dl.GetPlainText(proc); result <- err }()
	require.Eventually(t, func() bool { _, err := os.Stat(started); return err == nil }, 5*time.Second, 10*time.Millisecond)
	cancel()
	select {
	case err := <-result:
		require.ErrorIs(t, err, context.Canceled)
	case <-time.After(5 * time.Second):
		t.Fatal("PDF extraction blocked the query")
	}
	releaseInput, _ := documentInputs.local.acquireOrWait(file)
	if releaseInput != nil {
		releaseInput()
		t.Fatal("the converter still owns the document input")
	}
	n := int64(perProviderReads)
	if documentSlots.TryAcquire(n) {
		documentSlots.Release(n)
		t.Fatal("the running converter released its permit before returning")
	}
	require.NoError(t, os.WriteFile(release, nil, 0600))
	require.Eventually(t, func() bool { _, err := os.Stat(done); return err == nil }, 5*time.Second, 10*time.Millisecond)
}

func TestPlainTextCancellationWhileFetchingOrWaitingForConverter(t *testing.T) {
	for _, phase := range []string{"fetch", "converter admission"} {
		t.Run(phase, func(t *testing.T) {
			ctx, stop := context.WithTimeout(t.Context(), 10*time.Second)
			defer stop()
			caller, cancel := context.WithCancel(ctx)
			defer cancel()
			started, resume := make(chan struct{}), make(chan struct{})
			unblock := sync.OnceFunc(func() { close(resume) })
			reader := &blockedReader{
				closed: make(chan struct{}),
				read:   func([]byte) (int, error) { return 0, io.EOF },
			}
			service := &blockedReadService{name: "documents", open: func(_ context.Context, v *fileservice.IOVector) error {
				close(started)
				if phase == "fetch" {
					<-resume
				}
				*v.Entries[0].ReadCloserForRead = reader
				return nil
			}}
			proc := readTestProcess(process.WithStatementTimeout(caller, process.StatementTimeoutExecution), service)
			link := Datalink{Url: &url.URL{Path: "/document.docx"}, MoPath: "documents:document.docx", Size: -1}
			if phase == "converter admission" {
				n := int64(perProviderReads)
				require.NoError(t, documentSlots.Acquire(ctx, n))
				defer documentSlots.Release(n)
			}
			result := make(chan error, 1)
			done := make(chan struct{})
			go func() {
				defer close(done)
				_, err := link.GetPlainText(proc)
				result <- err
			}()
			defer func() { cancel(); unblock(); <-done }()
			select {
			case <-started:
			case <-ctx.Done():
				t.Fatal("document fetch did not start")
			}
			joinFetch := func() {
				n := int64(2 * perProviderReads)
				require.NoError(t, blockingReads.slots.Acquire(ctx, n))
				blockingReads.slots.Release(n)
			}
			if phase == "converter admission" {
				select {
				case <-reader.closed:
				case <-ctx.Done():
					t.Fatal("fetch waited for a converter permit")
				}
				joinFetch()
			}
			cancel()
			select {
			case err := <-result:
				require.ErrorIs(t, err, context.Canceled)
			case <-ctx.Done():
				t.Fatal("canceled request did not return")
			}
			if phase == "fetch" {
				release, _ := documentInputs.blocking.acquireOrWait(service.Name())
				if release != nil {
					release()
					t.Fatal("late fetch released its input permit before returning")
				}
				unblock()
				joinFetch()
				select {
				case <-reader.closed:
				default:
					t.Fatal("late reader was not closed")
				}
			}
			release, _ := documentInputs.blocking.acquireOrWait(service.Name())
			require.NotNil(t, release, "the input permit must be reusable after cleanup")
			release()
		})
	}
}

func TestPlainTextLargeInputWithStatementTimeout(t *testing.T) {
	path := filepath.Join(t.TempDir(), "document.docx")
	file, err := os.Create(path)
	require.NoError(t, err)
	t.Cleanup(func() { _ = file.Close() })
	archive := zip.NewWriter(file)
	text, err := archive.Create("word/document.xml")
	require.NoError(t, err)
	_, err = io.WriteString(text, "<document><body><p><r><t>hello</t></r></p></body></document>")
	require.NoError(t, err)
	asset, err := archive.CreateHeader(&zip.FileHeader{Name: "word/media/asset", Method: zip.Store})
	require.NoError(t, err)
	chunk := make([]byte, 1<<20)
	for range int(types.MaxBlobLen) / len(chunk) {
		_, err = asset.Write(chunk)
		require.NoError(t, err)
	}
	require.NoError(t, archive.Close())
	require.NoError(t, file.Close())

	proc := testutil.NewProc(t)
	proc.Base.SessionInfo.Account, proc.Base.SessionInfo.Role = "sys", "moadmin"
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	proc.Ctx = ctx
	dl, err := NewDatalink("file://"+path, proc)
	require.NoError(t, err)
	result, err := dl.GetPlainText(proc)
	require.NoError(t, err)
	require.Equal(t, "hello", strings.TrimSpace(string(result)))

	proc.Ctx = process.WithStatementTimeout(ctx, process.StatementTimeoutExecution)
	timed, err := dl.GetPlainText(proc)
	require.NoError(t, err)
	require.Equal(t, result, timed)
}

func TestHDFSDatalinkDeadlineUnblocksOpen(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	defer listener.Close()
	closed := make(chan struct{})
	go func() {
		conn, err := listener.Accept()
		if err == nil {
			_, _ = io.Copy(io.Discard, conn)
			_ = conn.Close()
		}
		close(closed)
	}()
	proc := testutil.NewProc(t)
	proc.Base.SessionInfo.Account, proc.Base.SessionInfo.Role = "tenant", "public"
	dl, err := NewDatalink("hdfs://"+listener.Addr().String()+"/model", proc)
	require.NoError(t, err)
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	proc.Ctx = process.WithStatementTimeout(ctx, process.StatementTimeoutExecution)
	started := time.Now()
	_, err = dl.ReadUpTo(proc, 64)
	t.Logf("HDFS read returned: %v", err)
	require.Error(t, err)
	require.Less(t, time.Since(started), 5*time.Second)
	select {
	case <-closed:
	case <-time.After(5 * time.Second):
		t.Fatal("HDFS socket was not closed")
	}
}

func (s *blockedReadService) Name() string {
	if s.name != "" {
		return s.name
	}
	return "shared"
}
func (s *blockedReadService) Read(ctx context.Context, v *fileservice.IOVector) error {
	return s.open(ctx, v)
}

type blockedReader struct {
	read   func([]byte) (int, error)
	closed chan struct{}
}

func (r *blockedReader) Read(p []byte) (int, error) { return r.read(p) }
func (r *blockedReader) Close() error               { close(r.closed); return nil }

func TestBorrowedDatalinkReadReturnsOnCancellation(t *testing.T) {
	for _, phase := range []string{"open", "body"} {
		t.Run(phase, func(t *testing.T) {
			started, finish := make(chan struct{}), make(chan struct{})
			unblock := sync.OnceFunc(func() { close(finish) })
			defer unblock()
			block := func() { close(started); <-finish }
			reader := &blockedReader{closed: make(chan struct{}), read: func([]byte) (int, error) {
				if phase == "body" {
					block()
				}
				return 0, io.EOF
			}}
			proc := testutil.NewProc(t)
			proc.Base.FileService = &blockedReadService{open: func(_ context.Context, v *fileservice.IOVector) error {
				*v.Entries[0].ReadCloserForRead = reader
				if phase == "open" {
					block()
				}
				return nil
			}}
			proc.Base.SessionInfo.Account, proc.Base.SessionInfo.Role = "sys", "moadmin"
			ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
			defer cancel()
			proc.Ctx = ctx
			dl := Datalink{MoPath: "shared:object", Size: -1}
			result := make(chan error, 1)
			go func() { _, err := dl.ReadUpTo(proc, 64); result <- err }()
			select {
			case <-started:
			case <-ctx.Done():
				t.Fatal("file operation did not start")
			}
			cancel()
			select {
			case err := <-result:
				require.ErrorIs(t, err, context.Canceled)
			case <-time.After(5 * time.Second):
				t.Fatal("query waited for the file service")
			}
			unblock()
			select {
			case <-reader.closed:
			case <-time.After(5 * time.Second):
				t.Fatal("late reader was not closed")
			}
		})
	}
}

func TestReadUpTo(t *testing.T) {
	fs := &blockedReadService{open: func(_ context.Context, v *fileservice.IOVector) error {
		*v.Entries[0].ReadCloserForRead = io.NopCloser(strings.NewReader("content"))
		return nil
	}}
	ctx := fileservice.WithSQLFileAccess(t.Context(), "sys", "moadmin")
	dl := Datalink{MoPath: "shared:object", Size: -1}
	data, err := dl.readBytes(ctx, fs, 7)
	require.NoError(t, err)
	require.Equal(t, "content", string(data))
	data, err = dl.readBytes(ctx, fs, 6)
	require.NoError(t, err)
	require.Equal(t, "conten", string(data))
}
