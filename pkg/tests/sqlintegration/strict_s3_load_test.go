// Copyright 2026 Matrix Origin
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package sqlintegration

import (
	"context"
	"database/sql"
	"fmt"
	"net/http"
	"net/http/httptest"
	"runtime"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	moruntime "github.com/matrixorigin/matrixone/pkg/common/runtime"
	"github.com/matrixorigin/matrixone/pkg/common/system"
	"github.com/matrixorigin/matrixone/pkg/embed"
	"github.com/stretchr/testify/require"
)

const (
	strictS3PartSize = 3 << 20
	strictS3RowSize  = 2048
	strictS3Rows     = 3 * strictS3PartSize / strictS3RowSize
	strictS3Header   = "id,payload\n"
	strictS3Key      = "input.csv"
	strictS3ETag     = `"strict-csv-v1"`
)

// #34310: verify strict CSV ranges from a real S3 LOAD, including a short
// candidate whose internal proof window mistakes a quoted LF for a restart.
func TestLoadCSVStrictS3BoundaryProof(t *testing.T) {
	runSQLIntegration(t, func(c embed.Cluster) {
		const readers = 3
		if workers, procs := system.GoMaxProcs(), runtime.GOMAXPROCS(0); min(workers, procs) < readers {
			system.SetGoMaxProcs(readers)
			defer func() {
				system.SetGoMaxProcs(workers)
				runtime.GOMAXPROCS(procs)
			}()
		}

		ctx, cancel := context.WithTimeout(t.Context(), 90*time.Second)
		defer cancel()
		cn, err := c.GetCNService(0)
		require.NoError(t, err)
		defer cleanupSQLIntegration(t, cn, "drop database if exists strict_s3_proof")
		db, err := sql.Open("mysql", fmt.Sprintf("dump:111@tcp(127.0.0.1:%d)/", cn.GetServiceConfig().CN.Frontend.Port))
		require.NoError(t, err)
		defer db.Close()
		conn, err := db.Conn(ctx)
		require.NoError(t, err)
		defer conn.Close()

		exec := func(t *testing.T, statement string) {
			t.Helper()
			_, err := conn.ExecContext(ctx, statement)
			require.NoError(t, err, statement)
		}
		exec(t, "create database strict_s3_proof")
		exec(t, "use strict_s3_proof")
		exec(t, "set max_dop=3")
		exec(t, "set sql_mode='STRICT_TRANS_TABLES'")
		exec(t, "create table loaded(id int, payload varchar(2048))")

		for _, tc := range []struct {
			name      string
			multiline bool
		}{
			{name: "ordinary"},
			{name: "quoted_multiline_with_ignore", multiline: true},
		} {
			t.Run(tc.name, func(t *testing.T) {
				body, start := strictS3CSV(tc.multiline)
				require.Len(t, body, int(start)+3*strictS3PartSize)
				firstGuess := start + strictS3PartSize
				firstCut, secondCut := firstGuess+strictS3RowSize, firstGuess+strictS3PartSize+2*strictS3RowSize
				expectedRanges := []int64{start, firstCut, firstCut, secondCut, secondCut, -1}
				// Both early windows begin at row starts. In the ordinary case
				// their first LF ends that row, defining the next two proof starts.
				windows := [2]int64{start + strictS3PartSize/3, start + 2*strictS3PartSize/3}
				var proofStarts []int64
				if !tc.multiline {
					proofStarts = []int64{start, windows[0] + strictS3RowSize, windows[1] + strictS3RowSize}
				}
				endpoint := newStrictS3TestEndpoint(t, body, proofStarts)
				ignore := ""
				if tc.multiline {
					ignore = " ignore 1 lines"
				}
				load := fmt.Sprintf(`load data url s3option{'endpoint'='%s','region'='us-east-1',
					'access_key_id'='fixture','secret_access_key'='fixture-secret','bucket'='bucket',
					'filepath'='%s'} into table loaded fields terminated by ',' enclosed by '"'
					lines terminated by '\n'%s parallel '%%t' strict 'true'`, endpoint.URL, strictS3Key, ignore)

				type rangePublication struct {
					readers int
					offsets []int64
				}
				observed := make(chan rangePublication, 1)
				var publications atomic.Int32
				testingContext := moruntime.MustGetTestingContext(cn.ServiceID())
				previous := testingContext.SetLoadDataTestConfig(moruntime.LoadDataTestConfig{
					Filepath: "/" + strictS3Key, MinSize: strictS3PartSize,
					OnRanges: func(n int, offsets []int64) {
						if publications.Add(1) == 1 {
							observed <- rangePublication{n, offsets}
						}
					},
				})
				defer testingContext.SetLoadDataTestConfig(previous)

				for _, parallel := range []bool{false, true} {
					exec(t, "truncate table loaded")
					before, _ := endpoint.snapshot()
					_, err := conn.ExecContext(ctx, fmt.Sprintf(load, parallel))
					requests, concurrent := endpoint.snapshot()
					requests = requests[len(before):]
					t.Logf("parallel=%t bytes=%d first_proof_concurrency=%d requests=%+v", parallel, len(body), concurrent, requests)
					require.NoError(t, err)

					checkStrictS3Rows(t, ctx, conn, tc.multiline)
					if !parallel {
						require.Zero(t, publications.Load())
						for _, request := range requests {
							require.Empty(t, request.ifMatch, "serial load should not perform conditional planning GETs")
						}
						continue
					}

					require.Equal(t, int32(1), publications.Load(), "one range publication for one object")
					select {
					case ranges := <-observed:
						t.Logf("P=%d offsets=%v", ranges.readers, ranges.offsets)
						require.Equal(t, readers, ranges.readers)
						require.Equal(t, expectedRanges, ranges.offsets)
					default:
						t.Fatal("missing range publication")
					}
					requireStrictS3ProofTrace(t, requests, windows, firstGuess, expectedRanges)
					if !tc.multiline {
						require.Equal(t, readers, concurrent, "first proof requests must all arrive before any can respond")
					}
				}
			})
		}
	})
}

func strictS3CSV(multiline bool) (string, int64) {
	var body strings.Builder
	if multiline {
		body.WriteString(strictS3Header)
	}
	start := int64(body.Len())
	body.Grow(strictS3Rows * strictS3RowSize)
	for id := range strictS3Rows {
		payload, quoted := strictS3Payload(id, multiline)
		fmt.Fprintf(&body, "%04d,", id)
		if quoted {
			body.WriteByte('"')
		}
		body.WriteString(payload)
		if quoted {
			body.WriteByte('"')
		}
		body.WriteByte('\n')
	}
	return body.String(), start
}

func strictS3Payload(id int, multiline bool) (string, bool) {
	// Four ID digits, comma and LF occupy six bytes; quotes occupy two more.
	padding := string(rune('a' + id%26))
	if multiline && id == strictS3PartSize/3/strictS3RowSize {
		return strings.Repeat(padding, 32) + ",\n" + strings.Repeat(padding, strictS3RowSize-8-34), true
	}
	return strings.Repeat(padding, strictS3RowSize-6), false
}

func checkStrictS3Rows(t *testing.T, ctx context.Context, conn *sql.Conn, multiline bool) {
	t.Helper()
	rows, err := conn.QueryContext(ctx, "select id,payload from loaded order by id")
	require.NoError(t, err)
	defer rows.Close()
	i := 0
	for rows.Next() {
		var id int
		var payload string
		require.NoError(t, rows.Scan(&id, &payload))
		require.Equal(t, i, id)
		want, _ := strictS3Payload(i, multiline)
		require.True(t, payload == want, "payload for row %d differs (length %d, want %d)", id, len(payload), len(want))
		i++
	}
	require.NoError(t, rows.Err())
	require.Equal(t, strictS3Rows, i)
}

type strictS3Request struct {
	method, byteRange, ifMatch, version string
}

type strictS3TestEndpoint struct {
	*httptest.Server
	mu         sync.Mutex
	requests   []strictS3Request
	concurrent int
}

func (e *strictS3TestEndpoint) snapshot() ([]strictS3Request, int) {
	e.mu.Lock()
	defer e.mu.Unlock()
	return slices.Clone(e.requests), e.concurrent
}

func newStrictS3TestEndpoint(t *testing.T, body string, proofStarts []int64) *strictS3TestEndpoint {
	t.Helper()
	endpoint := &strictS3TestEndpoint{}
	pending := make(map[string]struct{}, len(proofStarts))
	for _, start := range proofStarts {
		pending[fmt.Sprintf("bytes=%d", start)] = struct{}{}
	}
	release := make(chan struct{})
	fixtureDone := t.Context().Done()
	endpoint.Server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodHead && r.URL.Path == "/bucket" {
			w.WriteHeader(http.StatusOK)
			return
		}
		if r.URL.Path != "/bucket/"+strictS3Key || (r.Method != http.MethodHead && r.Method != http.MethodGet) {
			http.NotFound(w, r)
			return
		}

		request := strictS3Request{r.Method, r.Header.Get("Range"), r.Header.Get("If-Match"), r.URL.Query().Get("versionId")}
		left, right, _ := strings.Cut(request.byteRange, "-")
		endpoint.mu.Lock()
		endpoint.requests = append(endpoint.requests, request)
		_, expected := pending[left]
		wait := request.method == http.MethodGet && request.ifMatch == strictS3ETag && right != "" && expected
		if wait {
			delete(pending, left)
			endpoint.concurrent++
			if len(pending) == 0 {
				close(release)
			}
		}
		endpoint.mu.Unlock()
		if wait {
			select {
			case <-release:
			case <-fixtureDone:
				return
			case <-r.Context().Done():
				return
			}
		}

		w.Header().Set("ETag", strictS3ETag)
		w.Header().Set("x-amz-version-id", "strict-csv-v1")
		http.ServeContent(w, r, strictS3Key, time.Unix(1, 0), strings.NewReader(body))
	}))
	t.Cleanup(endpoint.Close)
	t.Logf("S3 endpoint=%s object=%s", endpoint.URL, strictS3Key)
	return endpoint
}

func requireStrictS3ProofTrace(t *testing.T, requests []strictS3Request, windows [2]int64, guess int64, offsets []int64) {
	t.Helper()
	var conditional []string
	var headIndexes []int
	firstConditional, lastConditional := -1, -1
	for i, request := range requests {
		require.Empty(t, request.version, "planning reads must target the current key")
		if request.method == http.MethodHead {
			headIndexes = append(headIndexes, i)
		}
		if request.ifMatch == "" {
			continue
		}
		require.Equal(t, strictS3ETag, request.ifMatch)
		require.Equal(t, http.MethodGet, request.method)
		conditional = append(conditional, request.byteRange)
		if firstConditional < 0 {
			firstConditional = i
		}
		lastConditional = i
	}

	// One HEAD is for SQL binding. The two surrounding conditional GETs
	// check the initial and final object identity during range planning.
	require.Len(t, headIndexes, 3)
	require.Less(t, headIndexes[1], firstConditional)
	require.Greater(t, headIndexes[2], lastConditional)
	require.Contains(t, conditional, fmt.Sprintf("bytes=%d-", guess))
	for _, window := range windows {
		require.Contains(t, conditional, fmt.Sprintf("bytes=%d-%d", window, window+4095))
	}
	if start := offsets[0]; start != 0 {
		require.Contains(t, conditional, "bytes=0-1048575", "validate the IGNORE restart on the bound object")
		require.Contains(t, conditional, fmt.Sprintf("bytes=%d-", start), "replay from the trusted start after the quoted LF")
	} else {
		require.NotContains(t, conditional, "bytes=0-", "ordinary cut uses bounded proof edges")
	}

	var execution []string
	for _, request := range requests[headIndexes[2]+1:] {
		if request.method == http.MethodGet && request.ifMatch == "" {
			execution = append(execution, request.byteRange)
		}
	}
	for i := 0; i < len(offsets); i += 2 {
		want := fmt.Sprintf("bytes=%d-", offsets[i])
		if end := offsets[i+1]; end >= 0 {
			want += fmt.Sprint(end - 1) // S3 end offsets are inclusive.
		}
		require.Contains(t, execution, want, "execute each published range")
	}
}
