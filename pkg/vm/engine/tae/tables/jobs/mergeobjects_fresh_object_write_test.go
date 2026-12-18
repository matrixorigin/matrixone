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
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/containers"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/db/dbutils"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/tables"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/tasks"
	"github.com/stretchr/testify/require"
)

func TestMergeObjectsPrepareNewWriterFreshObjectWrite(t *testing.T) {
	testTNObjectWrite(t, false)
}

func TestAppendableSnapshotPutReply(t *testing.T) {
	testTNObjectWrite(t, true)
}

type snapshotTestFactory struct{ *tables.DataFactory }

func (f snapshotTestFactory) MakeObjectFactory() catalog.ObjectDataFactory {
	return tables.ForNewAppendableID(f.DataFactory.MakeObjectFactory())
}

func testTNObjectWrite(t *testing.T, snapshot bool) {
	t.Helper()
	type scenario struct {
		name                          string
		tombstone, ack, stale, replay bool
	}
	cases := []scenario{{name: "data"}, {name: "tombstone", tombstone: true}}
	if snapshot {
		cases = []scenario{
			{name: "ack", ack: true},
			{name: "lost"},
			{name: "stale", stale: true},
			{name: "replayed ID", replay: true},
		}
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			const bucket = "fixture-bucket"
			const writeIDHeader = "X-Oss-Meta-Mo-Write-Id"
			segment := objectio.NewSegmentid()
			var meta *catalog.ObjectEntry
			if snapshot {
				table := catalog.MockStaloneTableEntry(42, catalog.MockSchema(1, 0))
				meta = catalog.NewStandaloneObject(table, types.TS{}, false)
				factory := tables.NewDataFactory(&dbutils.Runtime{}, "")
				if tc.replay {
					meta.InitData(factory)
				} else {
					meta.InitData(snapshotTestFactory{factory})
				}
				defer meta.GetObjectData().Close()
				segment = meta.ID().Segment()
			}
			file := objectio.BuildObjectName(segment, 0).String()
			path := "/" + bucket + "/" + file

			type request struct {
				method, path, query string
			}
			want := []request{
				{http.MethodHead, path, "objectMeta"},
				{http.MethodPut, path, ""},
			}
			if !tc.ack && !tc.replay {
				want = append(want, request{http.MethodHead, path, ""})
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
					if err != nil || size <= 0 || (r.ContentLength >= 0 && size != r.ContentLength) {
						t.Errorf("PUT received %d of %d bytes, write-id present %t, read error %v",
							size, r.ContentLength, writeID != "", err)
						w.WriteHeader(http.StatusBadRequest)
						return
					}
					if tc.ack {
						w.Header().Set("X-Oss-Hash-Crc64ecma", strconv.FormatUint(checksum.Sum64(), 10))
						w.WriteHeader(http.StatusOK)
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
					if tc.stale {
						w.Header().Set(writeIDHeader, "previous-attempt")
					}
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

			if snapshot {
				data := containers.MockBatch([]types.Type{types.T_int32.ToType()}, 3, 0, nil)
				task := NewFlushObjTask(tasks.WaitableCtx, 0, []uint16{0}, fs, meta, data, "test")
				defer task.release()
				if tc.stale || tc.replay {
					require.PanicsWithValue(t, "found EOF in Write", func() { _ = task.Execute(ctx) })
					require.Zero(t, task.stat.Rows())
				} else {
					require.NoError(t, task.Execute(ctx))
					require.EqualValues(t, 3, task.stat.Rows())
					require.Equal(t, file, task.stat.ObjectName().String())
				}
				mu.Lock()
				defer mu.Unlock()
				require.False(t, tables.ClaimFirstSnapshot(meta.GetObjectData()))
				require.Equal(t, !tc.replay, writeID != "")
				require.Equal(t, want, requests)
				return
			}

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
			require.NotEmpty(t, writeID)
			require.Equal(t, want, requests)
		})
	}
}
