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

package compile

import (
	"bytes"
	"fmt"
	"net/http"
	"net/http/httptest"
	"path"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/matrixorigin/matrixone/pkg/fileservice"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/external"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	plan2 "github.com/matrixorigin/matrixone/pkg/sql/plan"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/matrixorigin/matrixone/pkg/util/json"
	"github.com/stretchr/testify/require"
)

func TestParquetLoadFooterIdentityOnRemoteWorker(t *testing.T) {
	data := writeCompileInt32ParquetWithRowGroups(t, []int32{1, 2, 3, 4}, 2)
	var heads, gets, unsafeGets atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodHead {
			heads.Add(1)
		} else {
			gets.Add(1)
			// A current-object reader has no permission to read historical versions.
			if r.URL.Query().Has("versionId") || r.Header.Get("If-Match") != `"generation,1"` {
				unsafeGets.Add(1)
				w.WriteHeader(http.StatusForbidden)
				return
			}
		}
		w.Header().Set("ETag", `"generation,1"`)
		// Check both versioned and unversioned objects in one LOAD.
		if r.URL.Path != "/bucket/other.parquet" {
			w.Header().Set("X-Amz-Version-Id", "original")
		}
		http.ServeContent(w, r, "data.parquet", time.Time{}, bytes.NewReader(data))
	}))
	t.Cleanup(server.Close)
	input := &tree.ExternParam{
		ExParamConst: tree.ExParamConst{ScanType: tree.S3, Format: tree.PARQUET, Option: []string{"format", "parquet"}},
		ExParam: tree.ExParam{
			Ctx: fileservice.WithSQLFileAccess(t.Context(), "sys", "moadmin"), ExternType: int32(plan.ExternType_LOAD),
			S3Param: &tree.S3Parameter{Endpoint: server.URL, Region: "us-east-1", Bucket: "bucket", APIKey: "fixture", APISecret: "fixture"},
		},
	}
	paths := []string{"data.parquet", "other.parquet"}
	sizes := []int64{int64(len(data)), int64(len(data))}
	c := NewMockCompile(t)
	groups, _, err := c.readLoadParquetRowGroupMetadata(&plan.Node{}, input, paths, sizes)
	require.NoError(t, err)
	require.Len(t, groups, 4)
	require.EqualValues(t, 2, heads.Load())
	require.Positive(t, gets.Load())
	require.Zero(t, unsafeGets.Load())
	require.Len(t, input.ParquetLoadIdentities, 2)
	require.Empty(t, input.ParquetLoadIdentities[paths[1]].VersionID)
	require.Equal(t, `"generation,1"`, input.ParquetLoadIdentities[paths[1]].ETag)
	wire, err := resolvedShardParamJSON(input, paths[:1])
	require.NoError(t, err)
	// A legacy worker replays InitS3Param before it validates the format.
	// Even an explicit FORMAT option must leave that worker unable to read.
	checkLegacy := func(wire string) {
		t.Helper()
		var legacy tree.ExternParam
		require.NoError(t, json.Unmarshal([]byte(wire), &legacy))
		require.NoError(t, plan2.InitS3Param(&legacy))
		require.Equal(t, tree.ParquetLoadWireFormat, legacy.Format)
	}
	checkLegacy(wire)
	whole := *input
	whole.ParquetLoadIdentities = nil
	wholeWire, err := resolvedShardParamJSON(&whole, paths)
	require.NoError(t, err)
	checkLegacy(wholeWire)
	require.Equal(t, tree.PARQUET, input.Format)
	require.Equal(t, []string{"format", "parquet"}, input.Option)
	proc := testutil.NewProc(t)
	worker := external.NewArgument().WithEs(&external.ExternalParam{
		ExParamConst: external.ExParamConst{CreateSql: wire, FileList: paths[:1], FileSize: sizes[:1]},
		ExParam:      external.ExParam{Fileparam: new(external.ExFileparam)},
	})
	defer worker.Release()
	defer worker.Free(proc, false, nil)
	require.NoError(t, worker.Prepare(proc))
	require.Equal(t, tree.PARQUET, worker.Es.Extern.Format)
	require.Len(t, worker.Es.Extern.ParquetLoadIdentities, 1)
	id := worker.Es.Extern.ParquetLoadIdentities[paths[0]]
	require.Equal(t, "original", id.VersionID)
	require.Equal(t, `"generation,1"`, id.ETag)
	_, err = resolvedShardParamJSON(input, []string{"missing"})
	require.Error(t, err)
}

func TestParquetLoadReusesDiscoveryIdentity(t *testing.T) {
	data := writeCompileInt32ParquetWithRowGroups(t, []int32{1, 2, 3, 4}, 2)
	for _, provider := range []string{"amazon", "minio"} {
		t.Run(provider, func(t *testing.T) {
			var heads, gets atomic.Int32
			var incomplete, replaced, weak atomic.Bool
			tagFor := func(name string) string {
				if weak.Load() {
					return `W/"id,` + name + `"`
				}
				if name == "b.parquet" {
					return `"*"`
				}
				return `"W/id,` + name + `"`
			}
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if !strings.HasSuffix(r.URL.Path, ".parquet") {
					w.Header().Set("Content-Type", "application/xml")
					fmt.Fprint(w, "<ListBucketResult><Name>bucket</Name><IsTruncated>false</IsTruncated>")
					for _, name := range []string{"a.parquet", "b.parquet"} {
						fmt.Fprintf(w, "<Contents><Key>%s</Key><Size>%d</Size>", name, len(data))
						if !incomplete.Load() || name == "a.parquet" {
							fmt.Fprintf(w, "<ETag>%s</ETag>", tagFor(name))
						}
						fmt.Fprint(w, "</Contents>")
					}
					fmt.Fprint(w, "</ListBucketResult>")
					return
				}
				tag := tagFor(path.Base(r.URL.Path))
				if r.Method == http.MethodHead {
					heads.Add(1)
				} else {
					gets.Add(1)
					if r.Header.Get("If-Match") != tag || r.URL.Query().Has("versionId") {
						t.Errorf("unexpected condition for %s: %q", r.URL.Path, r.Header.Get("If-Match"))
						w.WriteHeader(http.StatusForbidden)
						return
					}
				}
				if replaced.Load() {
					tag = `"changed"`
				}
				w.Header().Set("ETag", tag)
				w.Header().Set("Last-Modified", "Mon, 21 Dec 2026 00:00:00 GMT")
				http.ServeContent(w, r, "data.parquet", time.Time{}, bytes.NewReader(data))
			}))
			t.Cleanup(server.Close)
			c := NewMockCompile(t)
			node := &plan.Node{ExternScan: &plan.ExternScan{Type: int32(plan.ExternType_LOAD)}}
			param := &tree.ExternParam{
				ExParamConst: tree.ExParamConst{ScanType: tree.S3, Format: tree.PARQUET, Filepath: "*.parquet"},
				ExParam: tree.ExParam{
					Ctx:     fileservice.WithSQLFileAccess(t.Context(), "sys", "moadmin"),
					S3Param: &tree.S3Parameter{Provider: provider, Endpoint: server.URL, Region: "us-east-1", Bucket: "bucket", APIKey: "fixture", APISecret: "fixture"},
				},
			}
			paths, sizes, err := c.getExternalFileListAndSize(node, param)
			require.NoError(t, err)
			require.Len(t, paths, 2)
			groups, _, err := c.readLoadParquetRowGroupMetadata(node, param, paths, sizes)
			require.NoError(t, err)
			require.Len(t, groups, 4)
			require.Positive(t, gets.Load())
			require.Zero(t, heads.Load())

			// A change after listing must fail, even before the first footer GET.
			replaced.Store(true)
			_, _, err = c.readLoadParquetRowGroupMetadata(node, param, paths, sizes)
			require.Error(t, err)
			require.Zero(t, heads.Load())
			replaced.Store(false)

			// An omitted ETag must never authorize an unguarded request.
			incomplete.Store(true)
			paths, sizes, err = c.getExternalFileListAndSize(node, param)
			require.NoError(t, err)
			_, _, err = c.readLoadParquetRowGroupMetadata(node, param, paths, sizes)
			require.NoError(t, err)
			require.Positive(t, heads.Load())

			// A direct file uses the size check's HEAD for the footer too.
			param.Filepath = "a.parquet"
			heads.Store(0)
			require.NoError(t, plan2.StatFile(param))
			param.Ctx = fileservice.WithSQLFileAccess(t.Context(), "sys", "moadmin")
			_, _, err = c.readLoadParquetRowGroupMetadata(node, param, []string{param.Filepath}, []int64{param.FileSize})
			require.NoError(t, err)
			require.EqualValues(t, 1, heads.Load())

			// A weak LIST tag needs HEAD. A weak HEAD without a version must
			// fail before GET, even when the SDK strips the trailing quote.
			incomplete.Store(false)
			weak.Store(true)
			heads.Store(0)
			gets.Store(0)
			param.Filepath = "*.parquet"
			paths, sizes, err = c.getExternalFileListAndSize(node, param)
			require.NoError(t, err)
			require.Empty(t, param.ParquetLoadIdentities)
			_, _, err = c.readLoadParquetRowGroupMetadata(node, param, paths, sizes)
			require.ErrorContains(t, err, "strong object validator")
			require.EqualValues(t, 1, heads.Load())
			require.Zero(t, gets.Load())
		})
	}
}
