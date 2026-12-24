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
	"bytes"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"github.com/matrixorigin/matrixone/pkg/fileservice"
	"github.com/matrixorigin/matrixone/pkg/pb/pipeline"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	"github.com/stretchr/testify/require"
)

func TestParquetLoadRejectsReplacement(t *testing.T) {
	const key = "data.parquet"
	data := parquetCoverageBytes(t)
	size := int64(len(data))
	var heads, gets, unconditional atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodHead {
			heads.Add(1)
			w.Header().Set("ETag", `"old"`)
			w.Header().Set("X-Amz-Version-Id", "original")
		} else {
			gets.Add(1)
			if r.URL.Query().Has("versionId") || r.Header.Get("If-Match") != `"old"` {
				unconditional.Add(1)
			}
			// Same size, different generation. ServeContent handles If-Match.
			w.Header().Set("ETag", `"new"`)
		}
		http.ServeContent(w, r, key, time.Time{}, bytes.NewReader(data))
	}))
	t.Cleanup(server.Close)
	ctx := fileservice.WithSQLFileAccess(t.Context(), "sys", "moadmin")
	input := &tree.ExternParam{
		ExParamConst: tree.ExParamConst{ScanType: tree.S3, Format: tree.PARQUET},
		ExParam: tree.ExParam{Ctx: ctx, ExternType: int32(plan.ExternType_LOAD), S3Param: &tree.S3Parameter{
			Endpoint: server.URL, Region: "us-east-1", Bucket: "bucket", APIKey: "fixture", APISecret: "fixture",
		}},
	}
	param := &ExternalParam{
		ExParamConst: ExParamConst{Ctx: ctx, Extern: input, FileSize: []int64{size}},
		ExParam:      ExParam{Fileparam: &ExFileparam{FileIndex: 1, Filepath: key}},
	}
	open := func(prefetch bool) error {
		var h ParquetHandler
		defer h.closeFS()
		return h.openFile(param, prefetch)
	}
	// Both the single-GET prefetch and serial ReaderAt must bind their GETs.
	require.ErrorContains(t, open(true), "object changed")
	require.ErrorContains(t, open(false), "object changed")
	require.EqualValues(t, 2, heads.Load())

	// Shards cannot refresh the generation independently, even on error.
	param.ParquetRowGroupShards = []*pipeline.ParquetRowGroupShard{{RowGroupEnd: 1}}
	require.ErrorContains(t, open(false), "missing Parquet LOAD file identity")
	input.ParquetLoadIdentities = map[string]fileservice.ObjectIdentity{key: {VersionID: "original", ETag: `"old"`, Size: size}}
	require.ErrorContains(t, open(false), "object changed")
	param.FileSize[0]++
	require.ErrorIs(t, open(false), fileservice.ErrObjectChanged)
	require.EqualValues(t, 2, heads.Load())
	require.EqualValues(t, 3, gets.Load())
	require.Zero(t, unconditional.Load())
}
