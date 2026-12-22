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
	"net/http"
	"net/http/httptest"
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
