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

package readutil

import (
	"context"
	"fmt"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/objectio/ioutil"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/pb/timestamp"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec"
	plan2 "github.com/matrixorigin/matrixone/pkg/sql/plan"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/matrixorigin/matrixone/pkg/vm/engine"
	"github.com/stretchr/testify/require"
)

// BenchmarkReaderOneBlock measures a whole reader life (open, read one small
// cached block, close): what a point query pays for each reader.
func BenchmarkReaderOneBlock(b *testing.B) {
	// scan copies the columns straight to the output; eq also loads the primary
	// key to search it; limit, over an unsorted block, loads every column.
	for _, kind := range []string{"scan", "eq", "limit"} {
		for _, ncols := range []int{1, 2, 4, 6, 8, 16, 32} {
			b.Run(fmt.Sprintf("%s/cols_%d", kind, ncols), func(b *testing.B) {
				benchmarkReaderOneBlock(b, kind, ncols)
			})
		}
	}
}

func benchmarkReaderOneBlock(b *testing.B, kind string, ncols int) {
	ctx := context.Background()
	fs := testutil.NewSharedFS()
	mp := mpool.MustNewZero()
	b.Cleanup(func() { mpool.DeleteMPool(mp) })
	tableDef := &plan.TableDef{
		Name:          "bench",
		Name2ColIndex: map[string]int32{},
		Pkey:          &plan.PrimaryKeyDef{Names: []string{"c0"}, PkeyColName: "c0"},
	}
	typs := make([]types.Type, 0, ncols)
	names := make([]string, 0, ncols)
	seqnums := make([]uint16, 0, ncols)
	for i := range ncols {
		name := fmt.Sprintf("c%d", i)
		typs = append(typs, types.T_int64.ToType())
		names = append(names, name)
		seqnums = append(seqnums, uint16(i))
		tableDef.Name2ColIndex[name] = int32(i)
		tableDef.Cols = append(tableDef.Cols, &plan.ColDef{
			Name: name, Seqnum: uint32(i), Primary: i == 0, Typ: plan.Type{Id: int32(types.T_int64)},
		})
	}
	input := batch.NewWithTypes(typs, mp)
	const rows = 16
	for _, vec := range input.Vecs {
		for r := range rows {
			require.NoError(b, vector.AppendFixed(vec, int64(r), false, mp))
		}
	}
	input.SetRowCount(rows)
	writer := ioutil.ConstructWriter(0, seqnums, -1, false, false, fs)
	_, err := writer.WriteBatch(input)
	require.NoError(b, err)
	_, _, err = writer.Sync(ctx)
	require.NoError(b, err)
	input.Clean(mp)
	stats := writer.GetObjectStats()
	source := &singlePersistedBlockSource{info: stats.ConstructBlockInfo(0)}
	want := rows
	var expr *plan.Expr
	var limit *plan.IndexReaderParam
	switch kind {
	case "eq":
		want = 1
		expr = MakeFunctionExprForTest("=", []*plan.Expr{
			MakeColExprForTest(0, types.T_int64, "c0"),
			plan2.MakePlan2Int64ConstExprWithType(5),
		})
		proc := testutil.NewProcess(b)
		b.Cleanup(proc.Free)
		var exes []colexec.ExpressionExecutor
		_, err = plan2.ReplaceFoldExpr(proc, expr, &exes)
		require.NoError(b, err)
		require.NoError(b, plan2.EvalFoldExpr(proc, expr, &exes))
		for _, exe := range exes {
			b.Cleanup(exe.Free)
		}
	case "limit":
		limit = &plan.IndexReaderParam{
			OrderBy: []*plan.OrderBySpec{{Expr: MakeColExprForTest(0, types.T_int64, "c0")}},
			Limit:   plan2.MakePlan2Uint64ConstExprWithType(uint64(rows)),
		}
	}
	output := batch.NewWithTypes(typs, mp)
	b.Cleanup(func() { output.Clean(mp) })
	b.ReportAllocs()
	for b.Loop() {
		source.emitted = false
		r, err := NewReader(ctx, mp, nil, fs, tableDef, timestamp.Timestamp{}, expr, source,
			GetThresholdForReader(1), engine.FilterHint{})
		if err != nil {
			b.Fatal(err)
		}
		r.SetIndexParam(limit)
		output.CleanOnlyData()
		if _, err = r.Read(ctx, names, nil, mp, output); err != nil || output.RowCount() != want {
			b.Fatal(output.RowCount(), err)
		}
		if err = r.Close(); err != nil {
			b.Fatal(err)
		}
	}
}
