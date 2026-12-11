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

package jobs

import (
	"encoding/base64"
	"hash/crc64"
	"io"
	"net/http"
	"net/http/httptest"
	"strconv"
	"sync"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/fileservice"
	"github.com/matrixorigin/matrixone/pkg/objectio"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/catalog"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/db/dbutils"
	"github.com/stretchr/testify/require"
)

func TestMergeObjectsPrepareNewWriterFreshObjectWrite(t *testing.T) {
	for _, tc := range []struct {
		name      string
		tombstone bool
	}{
		{name: "data"},
		{name: "tombstone", tombstone: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			const bucket = "fixture-bucket"
			const writeIDHeader = "X-Oss-Meta-Mo-Write-Id"
			segment := objectio.NewSegmentid()
			file := objectio.BuildObjectName(segment, 0).String()
			path := "/" + bucket + "/" + file

			type request struct {
				method, path, query string
			}
			want := []request{
				{http.MethodHead, path, "objectMeta"},
				{http.MethodPut, path, ""},
				{http.MethodHead, path, ""},
			}
			var mu sync.Mutex
			var requests []request
			var writeID string
			var size int64
			checksum := crc64.New(crc64.MakeTable(crc64.ECMA))
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				mu.Lock()
				defer mu.Unlock()

				got := request{r.Method, r.URL.Path, r.URL.RawQuery}
				step := len(requests)
				requests = append(requests, got)
				if step >= len(want) || got != want[step] {
					t.Errorf("unexpected OSS request %d: %s %s", step+1, r.Method, r.URL)
					w.WriteHeader(http.StatusBadRequest)
					return
				}
				switch {
				case got.query == "objectMeta":
					// OSS returns the error code in a header on HEAD.
					w.Header().Set("X-Oss-Err", base64.StdEncoding.EncodeToString([]byte("<Error><Code>NoSuchKey</Code></Error>")))
					w.WriteHeader(http.StatusNotFound)
				case got.method == http.MethodPut:
					var err error
					size, err = io.Copy(checksum, r.Body)
					writeID = r.Header.Get(writeIDHeader)
					if err != nil || size <= 0 || (r.ContentLength >= 0 && size != r.ContentLength) || writeID == "" {
						t.Errorf("PUT received %d of %d bytes, write-id present %t, read error %v",
							size, r.ContentLength, writeID != "", err)
						w.WriteHeader(http.StatusBadRequest)
						return
					}
					// The body has been accepted. Drop only the PUT response.
					conn, _, err := w.(http.Hijacker).Hijack()
					if err != nil {
						t.Errorf("drop OSS PUT reply: %v", err)
						return
					}
					_ = conn.Close()
				default:
					w.Header().Set(writeIDHeader, writeID)
					w.Header().Set("Content-Length", strconv.FormatInt(size, 10))
					w.Header().Set("X-Oss-Hash-Crc64ecma", strconv.FormatUint(checksum.Sum64(), 10))
					w.WriteHeader(http.StatusOK)
				}
			}))
			defer server.Close()

			fs, err := fileservice.NewS3FS(ctx, fileservice.ObjectStorageArguments{
				Name: "fresh-write-fixture",
				// The suffix selects the Aliyun backend. The SDK dials the loopback host.
				Endpoint:           server.URL + "/aliyuncs.com",
				Bucket:             bucket,
				KeyID:              "fixture-id",
				KeySecret:          "fixture-secret",
				NoBucketValidation: true,
			}, fileservice.DisabledCacheConfig, nil, true, true)
			require.NoError(t, err)
			defer fs.Close(ctx)

			schema := catalog.MockSchema(1, 0)
			pkIndex := int32(0)
			if tc.tombstone {
				schema = catalog.GetTombstoneSchema(schema)
				pkIndex = objectio.TombstoneAttr_PK_Idx
			}
			mp := mpool.MustNewZero()
			defer mpool.DeleteMPool(mp)
			commitTSIndex := pkIndex + 1
			bat := batch.NewWithSize(int(commitTSIndex + 1))
			defer bat.Clean(mp)
			if tc.tombstone {
				bat.Attrs = objectio.TombstoneAttrs_TN_Created
				bat.SetVector(objectio.TombstoneAttr_Rowid_Idx, vector.NewVec(types.T_Rowid.ToType()))
				rowID := types.NewRowIDWithObjectIDBlkNumAndRowID(objectio.NewObjectid(), 0, 0)
				require.NoError(t, vector.AppendFixed(bat.Vecs[objectio.TombstoneAttr_Rowid_Idx], rowID, false, mp))
			}
			bat.SetVector(pkIndex, vector.NewVec(types.T_int32.ToType()))
			bat.SetVector(commitTSIndex, vector.NewVec(types.T_TS.ToType()))
			require.NoError(t, vector.AppendFixed(bat.Vecs[pkIndex], int32(1), false, mp))
			require.NoError(t, vector.AppendFixed(bat.Vecs[commitTSIndex], types.BuildTS(1, 0), false, mp))
			bat.SetRowCount(1)

			task := &mergeObjectsTask{
				rt:          &dbutils.Runtime{Fs: fs},
				schema:      schema,
				segmentID:   segment,
				isTombstone: tc.tombstone,
			}
			writer := task.PrepareNewWriter()
			require.Equal(t, file, writer.GetName().String())
			_, err = writer.WriteBatch(bat)
			require.NoError(t, err)
			blocks, _, err := writer.Sync(ctx)
			require.NoError(t, err)
			require.Len(t, blocks, 1)

			mu.Lock()
			defer mu.Unlock()
			require.Equal(t, want, requests)
		})
	}
}
