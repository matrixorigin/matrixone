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

package client

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/matrixorigin/matrixone/pkg/fileservice"
	"github.com/matrixorigin/matrixone/pkg/pb/timestamp"
	metric "github.com/matrixorigin/matrixone/pkg/util/metric/v2"
	"github.com/matrixorigin/matrixone/pkg/util/toml"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/require"
)

func TestSharedRangeRecoveryUnblocksMaxActive(t *testing.T) {
	const (
		slots   = 4
		clients = 25
		data    = "0123456789abcdefghij"
		prefix  = 8
	)
	ctx, cancel := context.WithTimeout(t.Context(), 25*time.Second)
	defer cancel()
	resume := make(chan struct{})
	requests := make(chan *http.Request, clients)
	var hits atomic.Int64
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		call := hits.Add(1)
		select {
		case requests <- r.Clone(ctx):
		case <-ctx.Done():
			return
		}
		start := 0
		switch call {
		case 1:
		case 2:
			start = prefix
			// Keep all four transaction slots in the file read until
			// the test has observed all 21 waiters in transaction admission.
			select {
			case <-resume:
			case <-ctx.Done():
				return
			}
		default:
			w.WriteHeader(http.StatusInternalServerError)
			return
		}
		w.Header().Set("ETag", `"txn-range"`)
		w.Header().Set("Content-Length", fmt.Sprint(len(data)-start))
		w.Header().Set("Content-Range", fmt.Sprintf("bytes %d-%d/%d", start, len(data)-1, len(data)))
		w.WriteHeader(http.StatusPartialContent)
		if call == 1 {
			_, _ = io.WriteString(w, data[:prefix])
			w.(http.Flusher).Flush()
			select {
			case <-r.Context().Done():
			case <-ctx.Done():
			}
			return
		}
		_, _ = io.WriteString(w, data[start:])
	}))
	t.Cleanup(server.Close)
	cachePath := t.TempDir()
	disk, memory := toml.ByteSize(4<<20), toml.ByteSize(0)
	fs, err := fileservice.NewS3FS(ctx, fileservice.ObjectStorageArguments{
		Name: "range-admission", Endpoint: server.URL, Bucket: "bucket", Region: "us-east-1",
		KeyID: "fixture", KeySecret: "fixture", NoBucketValidation: true,
	}, fileservice.CacheConfig{DiskPath: &cachePath, DiskCapacity: &disk, MemoryCapacity: &memory}, nil, false, true)
	require.NoError(t, err)
	t.Cleanup(func() { fs.Close(context.Background()) })

	sender := newTestTxnSender()
	t.Cleanup(func() { require.NoError(t, sender.Close()) })
	client := NewTxnClient("", sender, WithTimestampWaiter(immediateTimestampWaiter{}), WithMaxActiveTxn(slots)).(*txnClient)
	client.Resume()
	t.Cleanup(func() { require.NoError(t, client.Close()) })

	baseline := testutil.ToFloat64(metric.FSFillWaiters)
	require.NoError(t, fs.PrefetchObject(ctx, fileservice.ObjectPrefetch{
		FilePath: "object", Size: int64(len(data)),
		Ranges: []fileservice.PrefetchRange{{Offset: 0, Size: int64(len(data))}}, Scan: &fileservice.PrefetchScan{},
	}))
	results := make(chan error, clients)
	var workers sync.WaitGroup
	t.Cleanup(workers.Wait)
	run := func() {
		op, err := client.New(ctx, timestamp.Timestamp{}, WithUserTxn())
		if err != nil {
			results <- err
			return
		}
		vec := &fileservice.IOVector{FilePath: "object", Policy: 272,
			Entries: []fileservice.IOEntry{{Offset: prefix, Size: int64(len(data) - prefix)}}}
		defer vec.Release()
		err = fs.Read(ctx, vec)
		if err == nil && string(vec.Entries[0].Data) != data[prefix:] {
			err = fmt.Errorf("wrong data from shared range: %q", vec.Entries[0].Data)
		}
		rollbackErr := op.Rollback(ctx)
		if err == nil {
			err = rollbackErr
		}
		results <- err
	}
	for range slots {
		workers.Go(run)
	}
	require.Eventually(t, func() bool {
		return testutil.ToFloat64(metric.FSFillWaiters) == baseline+slots
	}, 10*time.Second, time.Millisecond)
	for range clients - slots {
		workers.Go(run)
	}
	require.Eventually(t, func() bool {
		client.mu.RLock()
		defer client.mu.RUnlock()
		return client.mu.waitActiveTxns.size == clients-slots && client.atomic.activeTxnCount.Load() == slots
	}, 10*time.Second, time.Millisecond)
	require.Empty(t, results, "all four user slots are held by readers of the shared range")

	readRequest := func() *http.Request {
		t.Helper()
		select {
		case req := <-requests:
			return req
		case <-ctx.Done():
			t.Fatal(ctx.Err())
			return nil
		}
	}
	first, second := readRequest(), readRequest()
	require.Equal(t, "bytes=0-19", first.Header.Get("Range"))
	require.Equal(t, "bytes=8-19", second.Header.Get("Range"))
	require.Equal(t, `"txn-range"`, second.Header.Get("If-Match"))
	close(resume)
	for range clients {
		select {
		case err := <-results:
			require.NoError(t, err)
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}
	}
	require.Zero(t, client.atomic.activeTxnCount.Load())
	client.mu.RLock()
	queued, active := client.mu.waitActiveTxns.size, client.mu.users
	client.mu.RUnlock()
	require.Zero(t, queued)
	require.Zero(t, active)
	require.Equal(t, baseline, testutil.ToFloat64(metric.FSFillWaiters))
	require.EqualValues(t, 2, hits.Load(), "queued transactions reuse the same download or its cached bytes")
}
