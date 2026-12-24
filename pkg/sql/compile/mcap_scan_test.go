// Copyright 2021 Matrix Origin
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

package compile

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"iter"
	"os"
	"path/filepath"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/fileservice"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/external"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect/mysql"
	plan2 "github.com/matrixorigin/matrixone/pkg/sql/plan"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/matrixorigin/matrixone/pkg/vm"
	"github.com/stretchr/testify/require"
)

type mcapCompileStream struct {
	*bytes.Reader
	bytesRead, closes int
}

func (s *mcapCompileStream) Read(p []byte) (int, error) {
	n, err := s.Reader.Read(p)
	s.bytesRead += n
	return n, err
}

func (s *mcapCompileStream) Close() error {
	s.closes++
	return nil
}

type mcapCompileFS struct {
	*fileservice.MemoryFS
	data                map[string][]byte
	streams             map[string][]*mcapCompileStream
	lists, stats, reads int
}

func (fs *mcapCompileFS) Read(_ context.Context, v *fileservice.IOVector) error {
	fs.reads++
	if len(v.Entries) != 1 || v.Entries[0].Offset != 0 || v.Entries[0].Size != -1 || v.Entries[0].ReadCloserForRead == nil {
		return fmt.Errorf("unexpected MCAP data read")
	}
	b, ok := fs.data[v.FilePath]
	if !ok {
		return fmt.Errorf("unexpected MCAP file")
	}
	s := &mcapCompileStream{Reader: bytes.NewReader(b)}
	fs.streams[v.FilePath] = append(fs.streams[v.FilePath], s)
	*v.Entries[0].ReadCloserForRead = io.ReadCloser(s)
	return nil
}

func (fs *mcapCompileFS) List(ctx context.Context, path string) iter.Seq2[*fileservice.DirEntry, error] {
	fs.lists++
	return fs.MemoryFS.List(ctx, path)
}

func (fs *mcapCompileFS) StatFile(ctx context.Context, path string) (*fileservice.DirEntry, error) {
	fs.stats++
	return fs.MemoryFS.StatFile(ctx, path)
}

func TestMCAPCompiledSourceOneTraversal(t *testing.T) {
	for _, branches := range []int{1, 2} {
		t.Run(fmt.Sprint(branches), func(t *testing.T) {
			ctx := t.Context()
			mem, err := fileservice.NewMemoryFS("etl", fileservice.DisabledCacheConfig, nil)
			require.NoError(t, err)
			t.Cleanup(func() { mem.Close(context.Background()) })
			fs := &mcapCompileFS{MemoryFS: mem, data: make(map[string][]byte), streams: make(map[string][]*mcapCompileStream)}
			for _, name := range []string{"direct", "lz4"} {
				b, err := os.ReadFile(filepath.Join("..", "colexec", "external", "testdata", "mcap", name+".mcap"))
				require.NoError(t, err)
				path := "etl:/mcap/" + name + ".mcap"
				fs.data[path] = b
				require.NoError(t, fs.Write(ctx, fileservice.IOVector{FilePath: path, Entries: []fileservice.IOEntry{{Offset: 0, Size: int64(len(b)), Data: b}}}))
			}
			proc := testutil.NewProcess(t, testutil.WithFileService(fs))
			proc.Base.SessionInfo.Account = "sys"
			proc.Base.SessionInfo.Role = "moadmin"
			proc.SetResolveVariableFunc(func(string, bool, bool) (interface{}, error) { return "", nil })
			sql := "load data infile {'filepath'='etl:/mcap/*.mcap','format'='mcap'} into table dept from '/speed' (deptno,dname)"
			if branches > 1 {
				sql += ", into table t2 from '/camera' (a,b)"
			}
			stmt, err := mysql.ParseOne(ctx, sql, 1)
			require.NoError(t, err)
			defer stmt.Free()
			p, err := plan2.BuildPlan(plan2.NewMockCompilerContext(true, proc), stmt, false, nil)
			require.NoError(t, err)
			var scan *plan.Node
			for _, n := range p.GetQuery().Nodes {
				if n.NodeType == plan.Node_EXTERNAL_SCAN {
					require.Nil(t, scan)
					scan = n
				}
			}
			require.NotNil(t, scan)
			require.Zero(t, fs.reads)
			require.Empty(t, fs.streams)
			c := &Compile{proc: proc, ncpu: 4, addr: "local-cn", anal: &AnalyzeModule{qry: p.GetQuery()}}
			scopes, err := c.compileExternScan(scan)
			require.NoError(t, err)
			require.Len(t, scopes, 1)
			scope := scopes[0]
			defer scope.release()
			require.Equal(t, "local-cn", scope.NodeInfo.Addr)
			require.EqualValues(t, 1, scope.NodeInfo.Mcpu)
			require.Zero(t, fs.reads)
			require.Empty(t, fs.streams)
			op, ok := scope.RootOp.(*external.External)
			require.True(t, ok)
			defer op.Free(proc, false, nil)
			require.Len(t, op.Es.FileList, len(fs.data))
			for _, offset := range op.Es.FileOffsetTotal {
				require.Equal(t, []int64{0, -1}, offset.Offset)
			}
			require.NoError(t, op.Prepare(proc))
			n := 0
			for {
				result, err := op.Call(proc)
				require.NoError(t, err)
				if result.Batch != nil {
					n += result.Batch.RowCount()
				}
				if result.Status == vm.ExecStop {
					break
				}
			}
			require.Equal(t, 4*branches, n)
			require.Equal(t, len(fs.data), fs.reads)
			require.Len(t, fs.streams, len(fs.data))
			for path, data := range fs.data {
				require.Len(t, fs.streams[path], 1)
				require.Equal(t, len(data), fs.streams[path][0].bytesRead)
				require.Equal(t, 1, fs.streams[path][0].closes)
				t.Logf("targets=%d path=%s reads=1 bytes=%d closes=1", branches, path, len(data))
			}
			t.Logf("targets=%d rows=%d lists=%d stats=%d", branches, n, fs.lists, fs.stats)
		})
	}
}
