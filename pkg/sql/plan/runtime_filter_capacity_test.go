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

package plan

import (
	"testing"

	"github.com/matrixorigin/matrixone/pkg/container/types"
	planpb "github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/pb/statsinfo"
	"github.com/stretchr/testify/require"
)

// JOB 7c: an exact filter on cast_info.movie_id, a column the scan is not
// sorted by, admitted for 6,666 estimated build rows where join ordering
// estimated 53,297 (actual 14,194). It took the scan from the join's build
// domain and quadrupled its time. A filter on the sort key prunes blocks, and
// is admitted on the final estimate whatever ordering estimated.
func TestRuntimeFilterAdmissionUsesCapacityRowsOffSortKey(t *testing.T) {
	const tableRows, movieNdv, idNdv = 36_244_344, 2_300_000, 36_244_344
	intType := planpb.Type{Id: int32(types.T_int64), NotNullable: true}
	for _, tc := range []struct {
		name     string
		probeCol int32
		capacity float64
		admitted bool
	}{
		{"off the sort key, ordering agrees", 1, 0, true},
		{"off the sort key, ordering estimated more", 1, 53_297, false},
		{"on the sort key, ordering estimated more", 0, 5_000_000, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			b := newRuntimeFilterSingleTestBuilder(t, false)
			scan, build, join := b.qry.Nodes[0], b.qry.Nodes[1], b.qry.Nodes[2]
			scan.TableDef.TblId = 1
			scan.TableDef.Cols = []*planpb.ColDef{{Name: "id", Typ: intType}, {Name: "movie_id", Typ: intType}}
			scan.TableDef.Name2ColIndex = map[string]int32{"id": 0, "movie_id": 1}
			scan.Stats = &planpb.Stats{Cost: tableRows, Outcnt: tableRows, TableCnt: tableRows, BlockNum: 4426}
			build.Stats = &planpb.Stats{Cost: 6_666, Outcnt: 6_666, TableCnt: 6_666, BlockNum: 1, Selectivity: 1}
			join.JoinType = planpb.Node_INNER
			join.OnList = []*planpb.Expr{makeRuntimeFilterTestEq(intType, 1, 2, tc.probeCol, 0)}
			join.Stats = &planpb.Stats{Outcnt: 6_666, HashmapStats: &planpb.HashMapStats{HashmapSize: 6_666}}
			b.tag2Table = map[int32]*planpb.TableDef{1: scan.TableDef}
			cache := NewStatsCache()
			cache.Set(1, &statsinfo.StatsInfo{TableCnt: tableRows, NdvMap: map[string]float64{"id": idNdv, "movie_id": movieNdv}})
			b.compCtx = &statsCacheCompilerContext{MockCompilerContext: b.compCtx.(*MockCompilerContext), statsCache: cache}
			if tc.capacity > 0 {
				b.capacityRows = map[*planpb.Node]float64{build: tc.capacity}
			}

			b.generateNodeRuntimeFilter(2, 0)
			require.Equal(t, tc.admitted, len(scan.RuntimeFilterProbeList) > 0, "%v", scan.RuntimeFilterProbeList)
		})
	}
}
