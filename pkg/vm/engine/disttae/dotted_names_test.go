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

package disttae

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/objectio"
	"github.com/matrixorigin/matrixone/pkg/objectio/ioutil"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/readutil"
)

func TestLocalOrderedScanFindsDottedNames(t *testing.T) {
	ctx := t.Context()
	proc := testutil.NewProc(t)
	mp := proc.Mp()
	fs := testutil.NewSharedFS()
	defer fs.Close(ctx)

	// The columns pad, k and x.k have the values 0, 100 and 200.
	typ := types.T_int64.ToType()
	bat := batch.NewWithSize(3)
	defer bat.Clean(mp)
	for i := range bat.Vecs {
		bat.Vecs[i] = vector.NewVec(typ, mp)
		require.NoError(t, vector.AppendFixed(bat.Vecs[i], int64(i*100), false, mp))
	}
	bat.SetRowCount(1)
	writer := ioutil.ConstructWriter(0, []uint16{0, 1, 2}, -1, false, false, fs)
	_, err := writer.WriteBatch(bat)
	require.NoError(t, err)
	_, _, err = writer.Sync(ctx)
	require.NoError(t, err)
	stats := writer.GetObjectStats()
	var blocks objectio.BlockInfoSlice
	blk := stats.ConstructBlockInfo(0)
	blocks.AppendBlockInfo(&blk)

	table := &txnTable{db: &txnDatabase{}, tableDef: &plan.TableDef{
		Cols: []*plan.ColDef{
			{Name: "pad", Typ: typ.PlanType()}, {Name: "k", Seqnum: 1, Typ: typ.PlanType()}, {Name: "x.k", Seqnum: 2, Typ: typ.PlanType()},
		},
		Name2ColIndex: map[string]int32{"pad": 0, "k": 1, "x.k": 2},
	}}
	const unknown = int64(-1)
	for name, want := range map[string]int64{
		"k": 100, "t.k": 100, "t_1.1.k": 100, "T.K": 100,
		"t.x.k": 200, "t_1.1.x.k": 200,
		"x.k": unknown, // x.k without an alias, or k of the alias x
		// ColPos 0 is the column pad here. It must not be used.
		"t_1.1.missing": unknown, "missing": unknown, "": unknown,
	} {
		ls := &LocalDisttaeDataSource{fs: fs, ctx: ctx, table: table, rangeSlice: blocks}
		ls.OrderBy = []*plan.OrderBySpec{{Expr: readutil.MakeColExprForTest(0, types.T_int64, name)}}
		zms, nulls, err := ls.getBlockZMs(ctx)
		require.NoError(t, err, name)
		require.Len(t, zms, 1)
		require.Len(t, nulls, 1)
		require.Equal(t, want != unknown, zms[0].IsInited(), name)
		if want != unknown {
			require.Equal(t, want, types.DecodeInt64(zms[0].GetMinBuf()), name)
		}
	}
}
