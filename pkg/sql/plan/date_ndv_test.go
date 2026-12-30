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
	taeindex "github.com/matrixorigin/matrixone/pkg/vm/engine/tae/index"
	"github.com/stretchr/testify/require"
)

// A clustered fact table may cover the same date interval in many objects.
// Adding per-object distinct counts must not make a full calendar look selective.
func TestDateNDVRuntimeFilter(t *testing.T) {
	for _, tc := range []struct {
		name string
		rows float64
		want bool
	}{
		{"full calendar", 2556, false},
		{"one week", 7, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			b := newRuntimeFilterSingleTestBuilder(t, false)
			probe, build, join := b.qry.Nodes[0], b.qry.Nodes[1], b.qry.Nodes[2]
			key := planpb.Type{Id: int32(types.T_date)}
			probe.TableDef.Cols[0].Typ = key
			build.TableDef.Cols[0].Typ = key
			probe.TableDef.TblId = 41
			probe.TableDef.ClusterBy = &planpb.ClusterByDef{Name: "id"}
			probe.TableDef.Pkey = &planpb.PrimaryKeyDef{PkeyColName: "__mo_fake_pk_col"}
			probe.Stats.TableCnt, probe.Stats.Outcnt = 600_000_000, 600_000_000
			join.JoinType = planpb.Node_INNER
			join.OnList = []*planpb.Expr{makeRuntimeFilterTestEq(key, 1, 2, 0, 0)}
			join.Stats.HashmapStats.HashOnPK = false
			join.Stats.HashmapStats.HashmapSize = tc.rows
			build.Stats.Outcnt = tc.rows

			// A run of sorted objects covers many short date ranges. One
			// additional unsorted object spans the entire calendar.
			lo := types.DateFromCalendar(1992, 1, 1)
			hi := lo + 2555
			info := NewTableStatsInfo(1)
			info.DataTypes[0] = types.T_date.ToType()
			zm := taeindex.NewZM(types.T_date, 0)
			taeindex.UpdateZM(zm, types.EncodeDate(&lo))
			taeindex.UpdateZM(zm, types.EncodeDate(&hi))
			info.ColumnZMs[0] = zm
			info.ShuffleRanges[0] = NewShuffleRange(false)
			add := func(start, end int) {
				info.ShuffleRanges[0].Update(float64(lo)+float64(start), float64(lo)+float64(end), 1_000_000, 0)
				info.AccurateObjectNumber++
				info.TableRowCount += 1_000_000
				info.ColumnNDVs[0] += float64(end - start + 1)
				info.MaxNDVs[0] = max(info.MaxNDVs[0], float64(end-start+1))
			}
			for i := 0; i < 599; i++ {
				start := i % 25 * 100
				add(start, start+99)
			}
			add(0, 2555)
			s := NewStatsInfo()
			def := &TableDef{Cols: []*planpb.ColDef{probe.TableDef.Cols[0], {Name: "__mo_rowid"}}, ClusterBy: probe.TableDef.ClusterBy}
			UpdateStatsInfo(info, def, s)
			AdjustNDV(info, def, s)
			ctx := &statsCacheCompilerContext{MockCompilerContext: b.compCtx.(*MockCompilerContext), statsCache: NewStatsCache()}
			ctx.statsCache.Set(41, s)
			b.compCtx = ctx
			b.tag2Table = map[int32]*TableDef{1: probe.TableDef}
			b.generateRuntimeFilters(2)
			t.Logf("date NDV=%g, runtime filters=%d", s.NdvMap["id"], len(probe.RuntimeFilterProbeList))
			require.Equal(t, tc.want, len(probe.RuntimeFilterProbeList) == 1)
			require.Equal(t, float64(2556), s.NdvMap["id"])
		})
	}
}
