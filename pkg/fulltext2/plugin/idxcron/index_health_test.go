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

package idxcron

import (
	"strings"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/common/runtime"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/fulltext2"
	idxcronplugin "github.com/matrixorigin/matrixone/pkg/indexplugin/idxcron"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/util/executor"
	"github.com/matrixorigin/matrixone/pkg/vectorindex/sqlexec"
	"github.com/stretchr/testify/require"
)

func TestMaintenanceHealth(t *testing.T) {
	for _, tc := range []struct {
		chunks, live, base int64
		mode               string
	}{
		{TailChunkThreshold - 1, 69, 100, ""}, {TailChunkThreshold, 70, 100, "MERGE"}, {TailChunkThreshold + 1, 69, 100, "REBUILD"}, {TailChunkThreshold, 0, 0, "MERGE"},
	} {
		frames := int64(2)
		m, a := maintenanceHealth(fulltext2.TailUsage{Chunks: tc.chunks, Frames: &frames, Bytes: 99}, tc.live, tc.base)
		require.Equal(t, int64(2), m["tail_frame_count"])
		require.Equal(t, int64(99), m["tail_size_bytes"])
		if tc.base == 0 {
			require.NotContains(t, m, "base_dead_ratio")
		}
		if tc.mode == "" {
			require.Empty(t, a)
		} else {
			require.Len(t, a, 1)
			require.Equal(t, tc.mode, a[0].Params["mode"])
		}
	}
}

func TestEmptyGenerationMaintenance(t *testing.T) {
	old := TailChunkThreshold
	t.Cleanup(func() { TailChunkThreshold = old })
	TailChunkThreshold = 1

	rt := runtime.DefaultRuntime()
	runtime.SetupServiceBasedRuntime(t.Name(), rt)
	defer runtime.CompareAndDeleteServiceBasedRuntime(t.Name(), rt)
	sp := sqlexec.NewSqlProcessWithContext(sqlexec.NewSqlContext(t.Context(), t.Name(), nil, 0, nil))
	in := idxcronplugin.UpdatableInput{
		Sqlproc: sp, IndexName: "ft",
		TableDef: &plan.TableDef{DbName: "db", Indexes: []*plan.IndexDef{
			{IndexName: "ft", IndexAlgoTableType: catalog.FullText2Index_TblType_Storage, IndexTableName: "chunks"},
			{IndexName: "ft", IndexAlgoTableType: catalog.FullText2Index_TblType_Metadata, IndexTableName: "frames"},
		}},
	}

	mp := mpool.MustNewZero()
	t.Cleanup(func() {
		defer mpool.DeleteMPool(mp)
		require.Zero(t, mp.CurrNB())
	})
	chunks, bytes := int64(1), int64(44)
	cfg := fulltext2.TableConfig{DbName: "db", IndexTable: "chunks", MetadataTable: "frames"}
	rt.SetGlobalVariables(runtime.InternalSQLExecutor, executor.NewMemExecutor(func(sql string) (executor.Result, error) {
		require.Contains(t, sql, "FROM `db`.`chunks`")
		require.Contains(t, sql, "FROM `db`.`frames`")
		require.Contains(t, sql, "prefix_eq(index_id, 'cdc_tail:')")
		require.Contains(t, sql, "filesize = 44")
		require.NotContains(t, sql, "LENGTH(")
		// One marker followed by zero or one single-chunk CDC frames.
		values := []int64{chunks - 1}
		if strings.Contains(sql, "AS covered") {
			require.Contains(t, sql, "AS markers")
			values = []int64{chunks, bytes, chunks, 1}
		} else {
			require.Contains(t, sql, ") -")
		}
		cols := make([]types.Type, len(values))
		for i := range cols {
			cols[i] = types.T_int64.ToType()
		}
		res := executor.NewMemResult(cols, mp)
		res.NewBatchWithRowCount(1)
		for i, v := range values {
			require.NoError(t, executor.AppendFixedRows(res, i, []int64{v}))
		}
		return res.GetResult(), nil
	}))
	check := func(want bool) {
		t.Helper()
		ready, _, err := Hooks{}.Updatable(in)
		require.NoError(t, err)
		require.Equal(t, want, ready)
		tail, err := fulltext2.ReadTailUsage(sp, cfg)
		require.NoError(t, err)
		metrics, advice := maintenanceHealth(tail, 0, 0)
		require.Equal(t, chunks, metrics["tail_chunk_count"])
		require.Equal(t, chunks, metrics["tail_frame_count"])
		require.Equal(t, bytes, metrics["tail_size_bytes"])
		if want {
			require.Len(t, advice, 1)
			require.Equal(t, "MERGE", advice[0].Params["mode"])
		} else {
			require.Empty(t, advice)
		}
	}
	check(false)
	check(false) // no new work on the next tick
	chunks++
	bytes += 100
	check(true)
	TailChunkThreshold = 2
	check(false) // one real chunk plus the marker
}
