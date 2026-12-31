// Copyright 2026 Matrix Origin
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package table_scan

import (
	"testing"

	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/runtimefilter"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function"
	"github.com/stretchr/testify/require"
)

func dateRangePredicate(t testing.TB, pos int32, low, high types.Date) *plan.Expr {
	t.Helper()
	date := types.T_date.ToType()
	fn, err := function.GetFunctionByName(t.Context(), "between", []types.Type{date, date, date})
	require.NoError(t, err)
	bound := func(v types.Date) *plan.Expr {
		return plan.NewLiteralExpr(date.PlanType(), &plan.Literal{Value: &plan.Literal_Dateval{Dateval: int32(v)}})
	}
	return plan.NewFunctionExpr(types.T_bool.ToType().PlanType(),
		&plan.ObjectRef{ObjName: "between", Obj: fn.GetEncodedOverloadID()},
		[]*plan.Expr{lateTestCol(pos, date), bound(low), bound(high)})
}

func TestLocalDomainDateRange(t *testing.T) {
	const n = runtimefilter.LocalDomainBatchRows
	proc := domainOnlyProcess(t)
	mp := proc.Mp()
	typs := []types.Type{types.T_int64.ToType(), types.T_int32.ToType(), types.T_date.ToType()}
	input := batch.NewWithTypes(typs, mp)
	defer input.Clean(mp)
	start := types.DateFromCalendar(2010, 1, 1)
	for i := range n {
		require.NoError(t, vector.AppendFixed(input.Vecs[0], int64(i), i%97 == 0, mp))
		require.NoError(t, vector.AppendFixed(input.Vecs[1], int32(i/4), false, mp))
		require.NoError(t, vector.AppendFixed(input.Vecs[2], start+types.Date((i*701)%2400), i%71 == 0, mp))
	}
	input.SetRowCount(n)

	const ndv = 50_000_000
	domain, _ := runtimefilter.NewLocalDomain(types.T_int64, 1<<20, 1, 1, ndv)
	require.NotNil(t, domain)
	defer domain.Close()
	src, err := domain.Begin(proc, 0, 1)
	require.NoError(t, err)
	keys := vector.NewVec(typs[0], mp)
	defer keys.Free(mp)
	for i := range n {
		require.NoError(t, vector.AppendFixed(keys, int64(37*i), false, mp))
	}
	// Reuse a build batch to reach the first filter size above 1 MiB.
	for range (1 << 20) / n {
		require.NoError(t, src.AddVector(proc.Ctx, keys, n))
	}
	src.Complete(false)
	scan := NewArgument()
	defer scan.Release()
	defer scan.Free(proc, false, nil)
	scan.OutputAllocation = mp
	scan.Attrs = []string{"key", "payload", "date"}
	for _, typ := range typs {
		scan.Types = append(scan.Types, typ.PlanType())
	}
	scan.LocalDomainProbes = []runtimefilter.LocalDomainBinding{{Domain: domain, Column: "key", ProbeNDV: ndv}}
	scan.FilterExprs = []*plan.Expr{dateRangePredicate(t, 2, start, start+730)}
	scan.SetAnalyzeControl(0, true)
	require.NoError(t, scan.Prepare(proc))
	require.NoError(t, scan.waitLocalDomains(proc))
	scan.prepareReaderMembership(proc)
	request := scan.ctr.readerFilter
	require.NotNil(t, request)
	require.NotNil(t, request.Membership)
	both := request.Membership.SelectBoth
	require.NotNil(t, both)
	p := &scan.ctr.domainProbes[0]
	require.EqualValues(t, 2<<20, p.snapshot.FilterBytes)
	require.False(t, p.probe.WantsRowsRead())
	_, count, ok := scan.ctr.parkedExact.SelectRows(input.Vecs, n)
	require.True(t, ok)
	require.Greater(t, count, n/4)
	require.LessOrEqual(t, count, n/3)
	// Intersect the ordinary full probe with a scalar date comparison.
	mask := make([]uint8, n)
	require.True(t, p.bloom.TestFixedVectorInto(input.Vecs[0], mask))
	var want []int64
	for i, hit := range mask {
		if hit != 0 && i%97 != 0 && i%71 != 0 && (i*701)%2400 <= 730 {
			want = append(want, int64(i))
		}
	}
	require.NotEmpty(t, want)
	rows, tested, selected := both(input, scan.ctr.earlyColumns)
	require.True(t, selected)
	require.Equal(t, count, tested)
	require.Equal(t, want, rows)
	require.EqualValues(t, n, p.exactFirst)
	require.EqualValues(t, count, p.tested)
}
