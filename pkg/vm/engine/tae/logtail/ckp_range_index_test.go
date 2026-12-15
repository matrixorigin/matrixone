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

package logtail

import (
	"context"
	"encoding/base64"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/fileservice"
	"github.com/matrixorigin/matrixone/pkg/objectio"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/ckputil"
	"github.com/stretchr/testify/require"
)

func TestCheckpointRangeIndexAbandonsFailedWrite(t *testing.T) {
	ctx := t.Context()
	fs, err := fileservice.NewMemoryFS("checkpoint-test", fileservice.DisabledCacheConfig, nil)
	require.NoError(t, err)
	defer fs.Close(ctx)

	const prefix = "/checkpoint-fixture/"
	type putRequest struct{ key, writeID string }
	var mu sync.Mutex
	var puts []putRequest
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		key, ok := strings.CutPrefix(r.URL.Path, prefix)
		if !ok || key == "" {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		switch r.Method {
		case http.MethodHead:
			w.Header().Set("X-Oss-Err", base64.StdEncoding.EncodeToString([]byte("<Error><Code>NoSuchKey</Code></Error>")))
			w.WriteHeader(http.StatusNotFound)
		case http.MethodPut:
			payload, err := io.ReadAll(r.Body)
			if err != nil {
				w.WriteHeader(http.StatusBadRequest)
				return
			}
			mu.Lock()
			puts = append(puts, putRequest{key, r.Header.Get("X-Oss-Meta-Mo-Write-Id")})
			first := len(puts) == 1
			mu.Unlock()
			if first {
				w.WriteHeader(http.StatusForbidden)
				return
			}
			if err := fs.Write(r.Context(), fileservice.IOVector{
				FilePath: key,
				Entries:  []fileservice.IOEntry{{Size: int64(len(payload)), Data: payload}},
			}); err != nil {
				t.Errorf("store range index: %v", err)
				w.WriteHeader(http.StatusBadRequest)
				return
			}
			w.WriteHeader(http.StatusOK)
		default:
			w.WriteHeader(http.StatusBadRequest)
		}
	}))
	defer server.Close()
	oss, err := fileservice.NewS3FS(ctx, fileservice.ObjectStorageArguments{
		Name: "checkpoint-oss", Endpoint: server.URL + "/aliyuncs.com", Bucket: "checkpoint-fixture",
		KeyID: "fixture-id", KeySecret: "fixture-secret", NoBucketValidation: true,
	}, fileservice.DisabledCacheConfig, nil, true, true)
	require.NoError(t, err)
	defer oss.Close(ctx)

	mp := mpool.MustNewZero()
	defer mpool.DeleteMPool(mp)
	objects := ckputil.NewObjectListBatch()
	defer objects.Clean(mp)
	packer := types.NewPacker()
	defer packer.Close()
	id := objectio.NewObjectid()
	stats := objectio.NewObjectStatsWithObjectID(&id, false, false, false)
	const tableID = uint64(42)
	require.NoError(t, appendValToBatch(0, 1, tableID, ckputil.ObjectType_Data,
		*stats, types.BuildTS(10, 0), types.TS{}, packer, objects, mp))

	syncCheckpoint := func() (objectio.Location, []string, error) {
		t.Helper()
		sinker := ckputil.NewDataSinker(mp, fs)
		defer sinker.Close()
		require.NoError(t, sinker.Write(ctx, objects))
		return NewCheckpointDataWithSinker(sinker, mp).Sync(ctx, &rangeIndexWriteFS{FileService: fs, oss: oss})
	}
	loc, files, err := syncCheckpoint()
	require.ErrorContains(t, err, "403")
	require.Empty(t, loc)
	require.Empty(t, files)

	loc, files, err = syncCheckpoint()
	require.NoError(t, err)
	require.Len(t, files, 1)
	mu.Lock()
	captured := append([]putRequest(nil), puts...)
	mu.Unlock()
	require.Len(t, captured, 2)
	require.NotEmpty(t, captured[0].writeID)
	require.NotEmpty(t, captured[1].writeID)
	require.NotEqual(t, captured[0].key, captured[1].key)
	require.Equal(t, captured[1].key, loc.Name().String())

	reader := NewCKPReaderWithTableID_V2(CheckpointCurrentVersion, loc, tableID, mp, fs)
	require.NoError(t, reader.ReadMeta(ctx))
	ranges, err := reader.GetTableRanges(ctx)
	require.NoError(t, err)
	require.Len(t, ranges, 1)
	require.Equal(t, files[0], ranges[0].ObjectStats.ObjectName().String())
}

// The sinker persists its payload locally. Only Sync's range-index write uses OSS.
type rangeIndexWriteFS struct {
	fileservice.FileService
	oss *fileservice.S3FS
}

func (fs *rangeIndexWriteFS) Write(ctx context.Context, v fileservice.IOVector) error {
	return fs.oss.Write(ctx, v)
}
