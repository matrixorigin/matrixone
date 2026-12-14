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

package table_function

import (
	"net/url"
	"os"
	"path/filepath"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/stage"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/stretchr/testify/require"
)

func TestStageListCorrelatedRows(t *testing.T) {
	proc := testutil.NewProcess(t)
	proc.Base.SessionInfo.Account = "sys"
	proc.Base.SessionInfo.Role = "moadmin"
	dir := t.TempDir()
	for _, name := range []string{"a", "b"} {
		require.NoError(t, os.Mkdir(filepath.Join(dir, name), 0700))
		require.NoError(t, os.WriteFile(filepath.Join(dir, name, name+".txt"), []byte(name), 0600))
	}
	proc.GetStageCache().Set("docs", stage.StageDef{Id: 1, Name: "docs", Url: &url.URL{Scheme: stage.FILE_PROTOCOL, Path: dir}})
	tf := &TableFunction{Attrs: []string{"file"}}
	tf.ctr.retSchema = []types.Type{types.T_varchar.ToType()}
	v := vector.NewVec(types.T_varchar.ToType(), proc.Mp())
	defer v.Free(proc.Mp())
	for _, value := range []string{"stage://docs/a/", "stage://docs/b/", "", "stage://docs/a/"} {
		require.NoError(t, vector.AppendBytes(v, []byte(value), value == "", proc.Mp()))
	}
	tf.ctr.argVecs = []*vector.Vector{v}
	s := &stagelistState{}
	defer s.free(tf, proc, false, nil)
	for row, name := range []string{"a", "b", "", "a"} {
		require.NoError(t, s.start(tf, proc, row, nil))
		result, err := s.call(tf, proc)
		require.NoError(t, err)
		if name == "" {
			require.Nil(t, result.Batch)
		} else {
			require.Equal(t, 1, result.Batch.RowCount())
			require.Equal(t, filepath.Join(dir, name, name+".txt"), result.Batch.Vecs[0].GetStringAt(0))
		}
	}
	constant, err := vector.NewConstBytes(types.T_varchar.ToType(), []byte("stage://docs/b/"), 4, proc.Mp())
	require.NoError(t, err)
	defer constant.Free(proc.Mp())
	tf.ctr.argVecs[0] = constant
	require.NoError(t, s.start(tf, proc, 3, nil))
	require.Equal(t, filepath.Join(dir, "b", "b.txt"), s.batch.Vecs[0].GetStringAt(0))
	for _, typ := range []types.T{types.T_varchar, types.T_any} {
		null := vector.NewConstNull(typ.ToType(), 4, proc.Mp())
		tf.ctr.argVecs[0] = null
		require.NoError(t, s.start(tf, proc, 3, nil))
		require.Zero(t, s.batch.RowCount())
		null.Free(proc.Mp())
	}
}
