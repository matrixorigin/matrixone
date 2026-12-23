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

package jobs

import (
	"testing"

	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/defines"
	"github.com/matrixorigin/matrixone/pkg/fileservice"
	"github.com/matrixorigin/matrixone/pkg/objectio"
	"github.com/matrixorigin/matrixone/pkg/objectio/ioutil"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/catalog"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/common"
	"github.com/stretchr/testify/require"
)

func TestFlushLegacyNullColumn(t *testing.T) {
	fs, err := fileservice.NewMemoryFS(defines.SharedFileServiceName, fileservice.DisabledCacheConfig, nil)
	require.NoError(t, err)
	defer fs.Close(t.Context())
	for _, tc := range []struct {
		name    string
		col     catalog.ColDef
		nonNull bool
	}{
		{"legacy", catalog.ColDef{Type: types.T_any.ToType()}, false},
		{"key", catalog.ColDef{Type: types.T_any.ToType(), Primary: true}, false},
		{"typed", catalog.ColDef{Type: types.T_text.ToType()}, false},
		{"nonNull", catalog.ColDef{Type: types.T_any.ToType()}, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			schema := &catalog.Schema{ColDefs: []*catalog.ColDef{&tc.col}, SeqnumMap: map[uint16]int{3: 0}}
			id := objectio.NewObjectid()
			arena := objectio.NewArena(1024)
			defer arena.FreeBuffers()
			writer, err := ioutil.NewBlockWriterWithArena(fs, objectio.BuildObjectNameWithObjectID(&id), 0, []uint16{3}, false, arena)
			require.NoError(t, err)
			bat := batch.NewWithSize(1)
			defer bat.Clean(common.DefaultAllocator)
			src := vector.NewVec(types.T_any.ToType())
			src.SetLength(2)
			src.GetNulls().Add(0)
			if !tc.nonNull {
				src.GetNulls().Add(1)
			} else {
				// A stale bit past the end cannot make row 1 NULL.
				src.GetNulls().Add(2)
			}
			bat.Vecs[0] = src
			bat.SetRowCount(2)
			err = writeFlushBatch(writer, bat, schema, []uint16{3})
			if tc.name == "legacy" {
				require.NoError(t, err)
				_, _, err = writer.Sync(t.Context())
				require.NoError(t, err)
			} else {
				require.ErrorContains(t, err, "unresolved ANY")
			}
			require.Same(t, src, bat.Vecs[0])
			require.Equal(t, types.T_any, src.GetType().Oid)
		})
	}
}
