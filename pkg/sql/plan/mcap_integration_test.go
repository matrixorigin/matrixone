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

package plan

import (
	"context"
	"encoding/json"
	"fmt"
	"iter"
	"strings"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/fileservice"

	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	"github.com/stretchr/testify/require"
)

func TestMCAPLoadSharedPlan(t *testing.T) {
	_, proc, fsCtx := newLoadGlobTestCtx(t)
	proc.Base.SessionInfo.Account = "sys"
	proc.Base.SessionInfo.Role = "moadmin"
	writeLoadGlobFile(t, proc, fsCtx, "etl:/mcap/record.mcap", "no planner data reads")
	mock := NewMockOptimizer(true, proc)
	p, err := runOneStmt(mock, t, "load data infile {'filepath'='etl:/mcap/*.mcap','format'='mcap'} into table dept from '/a' (deptno,dname), into table t2 from '/b' (a,b)")
	require.NoError(t, err)
	q := p.GetQuery()
	require.True(t, q.LoadTag)
	require.Equal(t, 1, countNodeTypes(q)[plan.Node_EXTERNAL_SCAN])
	require.Equal(t, 2, countNodeTypes(q)[plan.Node_MULTI_UPDATE])
	require.Equal(t, 2, countNodeTypes(q)[plan.Node_SINK_SCAN])
	for _, n := range q.Nodes {
		if n.NodeType != plan.Node_EXTERNAL_SCAN {
			continue
		}
		var source tree.ExternParam
		require.NoError(t, json.Unmarshal([]byte(n.TableDef.Createsql), &source))
		require.Equal(t, []string{"/a", "/b"}, source.MCAPLoad.Topics)
		require.Len(t, source.MCAPLoad.Slots, 4)
		require.Equal(t, "etl:/mcap/*.mcap", source.Filepath)
	}
	for _, suffix := range []string{
		"into table dept from '/a', into table tpch.dept from '/b'",
		"into table dept from '/a' (x)",
	} {
		_, err = runOneStmt(mock, t, "load data infile {'filepath'='etl:/absent/*','format'='mcap'} "+suffix)
		require.Error(t, err)
		require.NotContains(t, err.Error(), "the file does not exist")
	}
}

func TestMCAPCreateValidatesUnprojectedColumns(t *testing.T) {
	mock := NewMockOptimizer(true, newPlanTestProcess(t))
	for _, column := range []string{"mcap_sequence int", "mcap_data varchar(20)", "mcap_log_time double", "extra date"} {
		_, err := runOneStmt(mock, t, "create external table invalid_mcap (a int, "+column+") infile {'filepath'='x.mcap','format'='mcap','topic'='/a'}")
		require.ErrorContains(t, err, "unsupported MCAP column role or type")
	}
}

// The generated listing has no retained directory-entry array in the provider.
// Exercise the MCAP consumer's limits without creating thousands of files.
type mcapListProbe struct {
	*fileservice.MemoryFS
	count, nameBytes int
	dirs             bool
	cancel           context.CancelFunc
}

func (fs *mcapListProbe) List(_ context.Context, _ string) iter.Seq2[*fileservice.DirEntry, error] {
	return func(yield func(*fileservice.DirEntry, error) bool) {
		for i := 0; i < fs.count; i++ {
			if i == 2 && fs.cancel != nil {
				fs.cancel()
			}
			if !yield(&fileservice.DirEntry{Name: fmt.Sprintf("%d%s", i, strings.Repeat("x", fs.nameBytes)), IsDir: fs.dirs, Size: 1}, nil) {
				return
			}
		}
	}
}

func TestMCAPFileDiscoveryLimits(t *testing.T) {
	for _, tc := range []struct {
		name, path       string
		count, nameBytes int
		dirs, cancel     bool
	}{
		{"at_limit", "etl:/*", 65536, 0, false, false},
		{"too_many_files", "etl:/*", 65537, 0, false, false},
		{"too_many_directories", "etl:/*/*.mcap", 65537, 0, true, false},
		{"path_bytes", "etl:/*", 17, 1 << 20, false, false},
		{"canceled", "etl:/*", 5, 0, false, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			mem, err := fileservice.NewMemoryFS("etl", fileservice.DisabledCacheConfig, nil)
			require.NoError(t, err)
			defer mem.Close(context.Background())
			ctx, cancel := context.WithCancel(fileservice.WithSQLFileAccess(t.Context(), "sys", "moadmin"))
			defer cancel()
			fs := &mcapListProbe{MemoryFS: mem, count: tc.count, nameBytes: tc.nameBytes, dirs: tc.dirs}
			if tc.cancel {
				fs.cancel = cancel
			}
			param := &tree.ExternParam{ExParamConst: tree.ExParamConst{Format: tree.MCAP, Filepath: tc.path, ScanType: tree.INFILE}, ExParam: tree.ExParam{Ctx: ctx, FileService: fs}}
			files, sizes, err := ReadDir(param)
			switch tc.name {
			case "at_limit":
				require.NoError(t, err)
				require.Len(t, files, tc.count)
				require.Len(t, sizes, tc.count)
			case "canceled":
				require.ErrorIs(t, err, context.Canceled)
			default:
				require.ErrorContains(t, err, "MCAP file list limit")
				require.Empty(t, files)
				require.Empty(t, sizes)
			}
		})
	}
}
