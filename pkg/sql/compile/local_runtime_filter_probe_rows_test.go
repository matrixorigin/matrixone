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
	"testing"

	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/objectio"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/runtimefilter"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/table_scan"
	"github.com/matrixorigin/matrixone/pkg/vm/engine"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/readutil"
	"github.com/stretchr/testify/require"
)

// Without the rows of the block list no key bitmap would ever pay.
func TestAddLocalDomainProbeRows(t *testing.T) {
	id := objectio.NewObjectid()
	stats := objectio.NewObjectStatsWithObjectID(&id, false, false, false)
	require.NoError(t, objectio.SetObjectStatsBlkCnt(stats, 2))
	require.NoError(t, objectio.SetObjectStatsRowCnt(stats, 10000))
	objects := &readutil.ObjListRelData{}
	objects.AppendObj(stats)
	objects.AppendObj(stats)

	blocks := readutil.NewBlockListRelationData(0)
	for i := range 3 {
		info := stats.ConstructBlockInfo(uint16(i % 2))
		blocks.AppendBlockInfo(&info)
	}

	for _, tc := range []struct {
		name string
		data engine.RelData
		plan bool
		want int64
	}{
		{"objects", objects, true, 20000},
		{"blocks", blocks, true, 8192 + 1808 + 8192},
		{"no bitmap planned", objects, false, 0},
		{"no list", nil, true, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			domain, _ := runtimefilter.NewLocalDomain(types.T_int64, 1000, 1, 1, 1e9)
			t.Cleanup(domain.Close)
			if tc.plan {
				domain.PlanBitmap()
			}
			scan := table_scan.NewArgument()
			scan.LocalDomainProbes = []runtimefilter.LocalDomainBinding{{Domain: domain}}
			s := &Scope{RootOp: scan}
			s.NodeInfo.Data = tc.data
			s.addLocalDomainProbeRows()
			require.Equal(t, tc.want, domain.ProbeRows())
		})
	}
}
