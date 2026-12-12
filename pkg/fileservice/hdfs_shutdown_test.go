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

package fileservice

import (
	"context"
	"crypto/rand"
	"errors"
	"io"
	"net"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestHDFSReadError(t *testing.T) {
	live := t.Context()
	canceled, cancel := context.WithCancel(live)
	cancel()
	deadline, stop := context.WithDeadline(live, time.Unix(0, 0))
	defer stop()

	// The SDK returns the last dial error if it tries another replica.
	retry := &net.OpError{Op: "dial", Net: "tcp", Err: context.Canceled}
	closed := &net.OpError{Op: "read", Net: "tcp", Err: net.ErrClosed}
	for _, err := range []error{retry, closed} {
		require.Equal(t, err, hdfsReadError(live, live, err))
		require.ErrorIs(t, hdfsReadError(deadline, live, err), context.DeadlineExceeded)
		require.ErrorIs(t, hdfsReadError(canceled, live, err), context.Canceled)
		require.ErrorIs(t, hdfsReadError(live, canceled, err), net.ErrClosed)
		require.ErrorIs(t, hdfsReadError(deadline, canceled, err), context.DeadlineExceeded)
	}
	require.NoError(t, hdfsReadError(canceled, canceled, nil))
	require.ErrorIs(t, hdfsReadError(deadline, live, io.ErrUnexpectedEOF), io.ErrUnexpectedEOF)
}

func TestHDFSWriterLifetime(t *testing.T) {
	listener, err := net.ListenTCP("tcp", &net.TCPAddr{IP: net.IPv4(127, 0, 0, 1)})
	require.NoError(t, err)
	defer listener.Close()
	require.NoError(t, listener.SetDeadline(time.Now().Add(5*time.Second)))
	ctx := t.Context()
	h, err := NewHDFS(ctx, ObjectStorageArguments{
		Endpoint: "hdfs://" + listener.Addr().String(), NoBucketValidation: true,
	}, nil)
	require.NoError(t, err)
	defer h.Close(context.Background())
	reader, err := listener.AcceptTCP()
	require.NoError(t, err)
	defer reader.Close()

	first, err := h.acquireWriter()
	require.NoError(t, err)
	releaseFirst := sync.OnceFunc(h.releaseWriter)
	defer releaseFirst()
	writer, err := listener.AcceptTCP()
	require.NoError(t, err)
	defer writer.Close()
	require.NoError(t, listener.Close())
	second, err := h.acquireWriter()
	require.NoError(t, err)
	releaseSecond := sync.OnceFunc(h.releaseWriter)
	defer releaseSecond()
	require.Same(t, first, second)

	require.NoError(t, h.Close(ctx))
	releaseFirst()
	require.ErrorIs(t, h.Write(ctx, "late", strings.NewReader("late"), nil, nil), os.ErrClosed)

	// The remaining writer must still reach the original connection.
	// Send EOF instead of a NameNode reply, then require the last release
	// to close the request stream.
	require.NoError(t, writer.CloseWrite())
	_, err = second.Stat("/still-writing")
	require.Error(t, err)
	releaseSecond()
	require.NoError(t, writer.SetReadDeadline(time.Now().Add(5*time.Second)))
	request, err := io.ReadAll(writer)
	require.NoError(t, err)
	require.Contains(t, string(request), "/still-writing")
}

func TestHDFSWriteSurvivesClose(t *testing.T) {
	if os.Getenv(hdfsNamenodeAddrEnv) == "" {
		t.Skipf("set %s to run the HDFS integration test", hdfsNamenodeAddrEnv)
	}
	addr := getHDFSTestAddr(t)
	for _, tc := range []struct {
		name string
		end  error
	}{
		{"success", io.EOF},
		{"source error", errors.New("source failed")},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			args := ObjectStorageArguments{
				Endpoint: addr, User: "root", Bucket: "user/root/mo-test/close-" + rand.Text(),
			}
			observer, err := NewHDFS(ctx, args, nil)
			require.NoError(t, err)
			defer observer.Close(context.Background())
			defer func() { require.NoError(t, observer.client.RemoveAll(observer.rootPath)) }()

			h, err := NewHDFS(ctx, args, nil)
			require.NoError(t, err)
			defer h.Close(context.Background())

			// Close from the source after staging bytes. Waiting for this
			// write would deadlock, and retiring its client would strand the file.
			source := io.MultiReader(strings.NewReader("new"), readerFunc(func([]byte) (int, error) {
				closing, cancel := context.WithTimeout(ctx, 5*time.Second)
				defer cancel()
				require.NoError(t, h.Close(closing))
				return 0, tc.end
			}))
			writeCtx, cancel := context.WithTimeout(ctx, 15*time.Second)
			defer cancel()
			writeErr := h.Write(writeCtx, "output", source, nil, nil)
			require.ErrorIs(t, h.Write(ctx, "late", strings.NewReader("late"), nil, nil), os.ErrClosed)

			// Inspect the raw directory through an independent client.
			entries, err := observer.client.ReadDir(observer.rootPath)
			require.NoError(t, err)
			if tc.end != io.EOF {
				require.ErrorIs(t, writeErr, tc.end)
				require.Empty(t, entries)
				return
			}
			require.NoError(t, writeErr)
			require.Len(t, entries, 1)
			require.Equal(t, "output", entries[0].Name())
			data, err := observer.client.ReadFile(observer.keyToPath("output"))
			require.NoError(t, err)
			require.Equal(t, "new", string(data))
		})
	}
}
