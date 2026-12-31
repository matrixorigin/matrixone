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
	"context"
	"fmt"
	"reflect"
	"testing"
	"time"

	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/objectio"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/runtimefilter"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/matrixorigin/matrixone/pkg/vm/engine"
	"github.com/matrixorigin/matrixone/pkg/vm/message"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
	"github.com/stretchr/testify/require"
)

func TestReaderMembershipTotalityUsesExecutableFilters(t *testing.T) {
	for _, location := range []string{"safe", "static", "runtime"} {
		t.Run(location, func(t *testing.T) {
			proc := testutil.NewProcess(t)
			t.Cleanup(proc.Free)
			scan := NewArgument()
			t.Cleanup(scan.Release)
			scan.Types = []plan.Type{{Id: int32(types.T_int32)}}
			scan.ctr.readerFilter = &engine.ReaderFilterRequest{Select: func(*batch.Batch, []int) (engine.ReaderFilterResult, error) {
				t.Fatal("admission must not execute a predicate")
				return engine.ReaderFilterResult{}, nil
			}}
			scan.ctr.allFilterExecutors = []colexec.ExpressionExecutor{nil}
			scan.ctr.domainProbes = []localDomainProbeState{{column: 0}}
			scan.FilterExprs = []*plan.Expr{lateTestCompare(t, ">", 0, 0)}
			if location != "safe" {
				unknown := lateTestCompare(t, ">", 0, 0)
				unknown.GetF().Func.Obj = -1
				if location == "runtime" {
					scan.RuntimeFilterExprs = []*plan.Expr{unknown}
				} else {
					scan.FilterExprs = []*plan.Expr{unknown}
				}
			}
			exact := objectio.NewExactScanState(compileExactScanFilter([]*plan.Expr{lateTestCompare(t, ">", 0, 0)}, scan.Types))
			require.NotNil(t, exact)
			scan.ctr.readerFilter.Exact = exact
			scan.prepareReaderMembership(proc)
			require.NotNil(t, scan.ctr.readerFilter.Membership)
			require.Equal(t, location == "safe", scan.ctr.readerFilter.Membership.PredicatesTotal)
			// Only a membership that can run in the reader parks the exact
			// program; otherwise the domain runs after the read either way.
			if location == "safe" {
				require.Nil(t, scan.ctr.readerFilter.Exact)
				require.Same(t, exact, scan.ctr.parkedExact)
			} else {
				require.Same(t, exact, scan.ctr.readerFilter.Exact)
				require.Nil(t, scan.ctr.parkedExact)
			}
		})
	}
}

type localDomainTestReader struct {
	engine.Reader
	values []int64
	nullAt int
	reads  int
}

func (r *localDomainTestReader) Read(_ context.Context, _ []string, _ *plan.Expr, mp *mpool.MPool, out *batch.Batch) (bool, error) {
	r.reads++
	if r.reads > 1 || len(r.values) == 0 {
		return true, nil
	}
	for i, value := range r.values {
		if err := vector.AppendFixed(out.Vecs[0], value, i == r.nullAt, mp); err != nil {
			return false, err
		}
	}
	out.SetRowCount(len(r.values))
	return false, nil
}

func (*localDomainTestReader) Close() error { return nil }

type membershipDecliningTestReader struct{ *localDomainTestReader }

func (r *membershipDecliningTestReader) ReadWithFilter(ctx context.Context, cols []string, early []int, request *engine.ReaderFilterRequest, mp *mpool.MPool, out *batch.Batch) (bool, error) {
	if r.reads == 0 {
		if err := out.Vecs[0].PreExtend(len(r.values), mp); err != nil {
			return false, err
		}
	}
	end, err := r.Read(ctx, cols, nil, mp, out)
	if err == nil && !end {
		_, err = request.Select(out, early)
	}
	return end, err
}

func TestLocalDomainScanSourceAndProbe(t *testing.T) {
	for _, tc := range []struct {
		name    string
		empty   bool
		ndv     float64
		pass    bool
		decline bool
		tight   bool
		limit   uint64
	}{
		{name: "complete domain filters before output", ndv: 10000},
		{name: "ordinary reader keeps post-read membership", ndv: 10000, decline: true},
		{name: "tight ordinary control", ndv: 20, pass: true, decline: true, tight: true},
		{name: "empty domain avoids probe read", empty: true, ndv: 10000},
		{name: "unprofitable probe keeps all rows", ndv: 20, pass: true},
		{name: "unknown probe NDV keeps all rows", pass: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			proc := testutil.NewProcess(t)
			proc.SetMessageBoard(message.NewMessageBoard())
			t.Cleanup(proc.Free)
			budget := process.MustNewExecutionResourceBudget(16<<20, 16<<20)
			g, err := budget.OpenGeneration(1)
			require.NoError(t, err)
			t.Cleanup(g.Close)
			require.NoError(t, proc.SetExecutionResourceBudgetForTesting(g))
			domain, _ := runtimefilter.NewLocalDomain(types.T_int64, 1000, 1, 1, 1000000)
			t.Cleanup(domain.Close)
			typ := plan.Type{Id: int32(types.T_int64)}
			var account *mpool.AllocationAccount
			if tc.tight {
				registry, err := mpool.NewAllocationAccountRegistry(1, 128)
				require.NoError(t, err)
				limit := tc.limit
				if limit == 0 {
					limit = 64
				}
				account, err = registry.Open(limit)
				require.NoError(t, err)
				t.Cleanup(func() {
					require.Zero(t, account.Snapshot().Used)
					_, _, err := registry.CompleteTerminal(account)
					require.NoError(t, err)
				})
			}
			makeScan := func(id int) *TableScan {
				s := NewArgument().WithTypes([]plan.Type{typ})
				s.Attrs = []string{"id"}
				s.SetAnalyzeControl(id, true)
				s.SetMaxParallel(1)
				t.Cleanup(func() {
					s.Free(proc, false, nil)
					s.closeReader()
					s.Release()
				})
				return s
			}
			source := makeScan(0)
			sourceReader := &localDomainTestReader{values: []int64{1, 2}, nullAt: -1}
			if tc.empty {
				sourceReader.values = nil
			}
			source.Reader = sourceReader
			source.LocalDomainBuilds = []runtimefilter.LocalDomainBinding{{Domain: domain, Column: "id"}}
			probe := makeScan(1)
			if tc.tight {
				probe.ProjectList = []*plan.Expr{lateTestCol(0, types.T_int64.ToType())}
				fn, err := function.GetFunctionByName(proc.Ctx, "isnotnull", []types.Type{types.T_int64.ToType()})
				require.NoError(t, err)
				probe.FilterExprs = []*plan.Expr{{Typ: types.T_bool.ToType().PlanType(), Expr: &plan.Expr_F{F: &plan.Function{
					Func: &plan.ObjectRef{ObjName: "isnotnull", Obj: fn.GetEncodedOverloadID()}, Args: []*plan.Expr{lateTestCol(0, types.T_int64.ToType())},
				}}}}
			}
			probeReader := &localDomainTestReader{values: []int64{1, 2, 99, 0}, nullAt: 3}
			if tc.tight {
				probeReader.values, probeReader.nullAt = []int64{1, 99, 99, 99, 99, 99, 99, 99}, -1
				allocation, err := proc.Mp().WithAccount(account, mpool.AllocationOwnerSelection, 1, mpool.AllocationCapacityClassDefault)
				require.NoError(t, err)
				probe.OutputAllocation = allocation
			}
			probe.Reader = probeReader
			if tc.decline {
				probe.Reader = &membershipDecliningTestReader{probeReader}
			}
			probe.LocalDomainProbes = []runtimefilter.LocalDomainBinding{{Domain: domain, Column: "id", ProbeNDV: tc.ndv}}
			require.NoError(t, source.Prepare(proc))
			require.NoError(t, probe.Prepare(proc))
			predicateCalls := 0
			var predicateInput *batch.Batch
			if tc.decline {
				if old := probe.ctr.readerFilter; old != nil {
					if old.Exact != nil {
						old.Exact.Close()
					}
					old.FreeMembership(proc.Mp())
				}
				probe.ctr.readerFilter = &engine.ReaderFilterRequest{
					Select: func(input *batch.Batch, _ []int) (engine.ReaderFilterResult, error) {
						predicateCalls++
						predicateInput = input
						probe.ctr.filterReadMetrics = true
						return engine.ReaderFilterResult{All: true}, nil
					},
					Membership: &engine.ReaderMembershipFilter{Columns: []int{0}, Select: func(*batch.Batch, []int) (engine.ReaderFilterResult, error) {
						t.Fatal("the ordinary reader does not execute the optional membership callback")
						return engine.ReaderFilterResult{}, nil
					}},
				}
			}
			for {
				result, err := source.Call(proc)
				require.NoError(t, err)
				if result.Batch == nil {
					break
				}
			}
			result, err := probe.Call(proc)
			require.NoError(t, err)
			if tc.decline {
				require.Equal(t, 1, predicateCalls)
				if !tc.pass {
					require.False(t, probe.ctr.readerFilter.Membership.Bypass)
				}
			}
			if tc.empty {
				require.Nil(t, result.Batch)
				require.Zero(t, probeReader.reads)
			} else if tc.tight {
				require.Same(t, predicateInput, result.Batch)
				require.Equal(t, probeReader.values, vector.MustFixedColNoTypeCheck[int64](result.Batch.Vecs[0]))
				require.EqualValues(t, 64, account.Snapshot().Used)
			} else if tc.pass {
				require.Equal(t, len(probeReader.values), result.Batch.RowCount())
				require.True(t, result.Batch.Vecs[0].IsNull(3), "PASS must not perform even NULL rejection")
			} else {
				require.NotNil(t, result.Batch)
				values := vector.MustFixedColNoTypeCheck[int64](result.Batch.Vecs[0])
				require.Contains(t, values, int64(1))
				require.Contains(t, values, int64(2))
				require.NotContains(t, values, int64(0), "ordinary equality cannot match a NULL probe")
				require.Equal(t, int64(4), probe.ctr.domainProbes[0].tested)
				require.Equal(t, int64(4-len(values)), probe.ctr.domainProbes[0].rejected)
			}
			source.Reset(proc, false, nil)
			probe.Reset(proc, false, nil)
			domain.Close()
			require.Zero(t, g.Snapshot().Used)
		})
	}
}

// endScan flushes this producer before releaseLocalDomains records stats.
// Leave another source outstanding so completion does no domain-wide work.
func TestScanReportsBufferedFlush(t *testing.T) {
	proc := testutil.NewProcess(t)
	proc.SetMessageBoard(message.NewMessageBoard())
	domain, _ := runtimefilter.NewLocalDomain(types.T_int64, 1000, 2, 1, 1e6)
	require.NotNil(t, domain)
	t.Cleanup(domain.Close)
	scan := &TableScan{Attrs: []string{"key"}, Types: []plan.Type{{Id: int32(types.T_int64)}}}
	scan.resetAnalyzer()
	scan.SetMaxParallel(2)
	scan.LocalDomainBuilds = []runtimefilter.LocalDomainBinding{{Domain: domain, Column: "key"}}
	require.NoError(t, scan.prepareLocalDomains(proc))
	require.Len(t, scan.ctr.domainSources, 1)
	bat := batch.NewWithSize(1)
	t.Cleanup(func() { bat.Clean(proc.Mp()) })
	bat.Vecs[0] = testutil.MakeInt64Vector([]int64{1, 2}, nil, proc.Mp())
	bat.SetRowCount(2)
	scan.ctr.buf = bat
	require.NoError(t, scan.applyLocalDomains(proc))
	add := scan.ctr.domainSources[0].elapsed
	_, before, _ := domain.Stats()
	scan.endScan(nil)
	scan.releaseLocalDomains()
	_, after, _ := domain.Stats()
	stats := scan.OpAnalyzer.GetOpStats().ExtraStats
	require.Equal(t, int64(2), stats["RuntimeDomainBuildRows"])
	require.Equal(t, int64(add+after-before), stats["RuntimeDomainBuildElapsedNs"])
}

func TestLocalDomainProbeConstantAndShape(t *testing.T) {
	for _, name := range []string{"constant", "full constant", "constant NULL", "full constant NULL", "wrong type", "short flat vector"} {
		t.Run(name, func(t *testing.T) {
			proc := testutil.NewProcess(t)
			proc.SetMessageBoard(message.NewMessageBoard())
			t.Cleanup(proc.Free)
			domain, _ := runtimefilter.NewLocalDomain(types.T_int64, 1000, 1, 1, 1000000)
			t.Cleanup(domain.Close)
			source, err := domain.Begin(proc, 0, 1)
			require.NoError(t, err)
			keys := testutil.MakeInt64Vector([]int64{7}, nil, proc.Mp())
			t.Cleanup(func() { keys.Free(proc.Mp()) })
			require.NoError(t, source.AddVector(proc.Ctx, keys, 1))
			source.Complete(false)
			bloom, empty, err := domain.Wait(proc.Ctx)
			require.NoError(t, err)
			require.False(t, empty)
			var probe *vector.Vector
			switch name {
			case "constant":
				probe, err = vector.NewConstFixed(types.T_int64.ToType(), int64(7), 1, proc.Mp())
			case "full constant":
				probe, err = vector.NewConstFixed(types.T_int64.ToType(), int64(7), 3, proc.Mp())
			case "full constant NULL":
				probe = vector.NewConstNull(types.T_int64.ToType(), 3, proc.Mp())
			case "constant NULL":
				probe = vector.NewConstNull(types.T_int64.ToType(), 1, proc.Mp())
			case "wrong type":
				probe = testutil.MakeInt32Vector([]int32{7, 7, 7}, nil, proc.Mp())
			default:
				probe = testutil.MakeInt64Vector([]int64{7}, nil, proc.Mp())
			}
			require.NoError(t, err)
			bat := batch.NewWithSize(1)
			bat.Vecs[0] = probe
			bat.SetRowCount(3)
			t.Cleanup(func() { bat.Clean(proc.Mp()) })
			scan := &TableScan{ctr: container{buf: bat, domainRows: make([]int64, 0, 3),
				domainProbes: []localDomainProbeState{{domain: domain, bloom: bloom, probe: domain.NewProbe(bloom), mask: make([]uint8, 3)}}}}
			require.NoError(t, scan.applyLocalDomains(proc))
			if name == "constant NULL" || name == "full constant NULL" {
				require.Zero(t, bat.RowCount())
			} else {
				require.Equal(t, 3, bat.RowCount())
			}
			state := scan.ctr.domainProbes[0]
			if name == "wrong type" || name == "short flat vector" {
				require.True(t, state.pass)
				require.Equal(t, int64(3), state.bypassed)
			} else {
				require.Equal(t, int64(3), state.tested)
			}
		})
	}
}

func TestOrderedBitmapMixedBlocks(t *testing.T) {
	proc := testutil.NewProcess(t)
	t.Cleanup(proc.Free)
	proc.SetMessageBoard(message.NewMessageBoard())
	g, err := process.MustNewExecutionResourceBudget(128<<20, 128<<20).OpenGeneration(1)
	require.NoError(t, err)
	t.Cleanup(g.Close)
	require.NoError(t, proc.SetExecutionResourceBudgetForTesting(g))
	d, _ := runtimefilter.NewLocalDomain(types.T_int64, 1000, 2, 2, 1e6)
	t.Cleanup(d.Close)
	d.PlanOrderedBitmap(d.OrderedBitmapCost(1, 4096, 10e6, 1000, false))
	require.NoError(t, d.PrepareOrderedBitmap(proc))
	for i := range 2 {
		func() {
			s, err := d.Begin(proc, i, 2)
			require.NoError(t, err)
			v := testutil.MakeInt64Vector([]int64{42}, nil, proc.Mp())
			defer v.Free(proc.Mp())
			require.NoError(t, s.AddVector(proc.Ctx, v, 1))
			s.Complete(false)
		}()
	}
	ctx, cancel := context.WithTimeout(proc.Ctx, 30*time.Second)
	defer cancel()
	b, _, err := d.Wait(ctx)
	require.NoError(t, err)
	input := batch.NewWithSize(1)
	t.Cleanup(func() { input.Clean(proc.Mp()) })
	keys := make([]int64, 1024)
	for i := range keys {
		keys[i] = int64(i)
	}
	input.Vecs[0] = testutil.MakeInt64Vector(keys, nil, proc.Mp())
	input.SetRowCount(len(keys))
	scan := &TableScan{ctr: container{domainRows: make([]int64, 0, len(keys)),
		domainProbes: []localDomainProbeState{{domain: d, probe: d.NewProbe(b), bloom: b, snapshot: d.Snapshot(), mask: make([]byte, len(keys))}}}}
	scan.resetAnalyzer()
	for i, sorted := range []bool{false, true, false, false} {
		input.Vecs[0].SetSorted(i == 2)
		*scan.ctr.domainProbes[0].probe.SortedBlockHint() = sorted
		rows, all, err := scan.selectLocalDomains(proc, input)
		require.NoError(t, err)
		require.False(t, all)
		require.Contains(t, rows, int64(42))
		if sorted || i == 2 {
			require.Equal(t, []int64{42}, rows)
		}
	}
	scan.releaseLocalDomains()
	stats := scan.OpAnalyzer.GetOpStats().ExtraStats
	require.EqualValues(t, 2*len(keys), stats["RuntimeDomainBitmapRows"])
	require.EqualValues(t, 4*len(keys), stats["RuntimeDomainTestedRows"])
	require.EqualValues(t, 1, stats["RuntimeDomainOrderedNoWait"])
	require.EqualValues(t, 1, stats["RuntimeDomainOrderedReady"])

	// A broad estimate can still meet a narrow block. Keep the reader's
	// predicate-first shortcut there and use a full test on a broad block.
	values := vector.NewVec(types.T_int32.ToType(), proc.Mp())
	input.Vecs = append(input.Vecs, values)
	for i := range keys {
		require.NoError(t, vector.AppendFixed(values, int32(i), false, proc.Mp()))
	}
	for _, limit := range []int32{256, 512} {
		func() {
			scan := &TableScan{ctr: container{domainRows: make([]int64, 0, len(keys)),
				domainProbes: []localDomainProbeState{{domain: d, probe: d.NewProbe(b), bloom: b, snapshot: d.Snapshot(), mask: make([]byte, len(keys))}}}}
			defer scan.releaseLocalDomains()
			scan.resetAnalyzer()
			scan.Types = []plan.Type{{Id: int32(types.T_int64)}, {Id: int32(types.T_int32)}}
			scan.FilterExprs = []*plan.Expr{lateTestCompare(t, "<", 1, limit)}
			scan.ctr.allFilterExecutors = []colexec.ExpressionExecutor{nil}
			scan.ctr.readerFilter = &engine.ReaderFilterRequest{
				Select: func(*batch.Batch, []int) (engine.ReaderFilterResult, error) { return engine.ReaderFilterResult{}, nil },
				Exact:  objectio.NewExactScanState(compileExactScanFilter(scan.FilterExprs, scan.Types)),
			}
			scan.prepareReaderMembership(proc)
			member := scan.ctr.readerFilter.Membership
			require.NotNil(t, member.SelectBoth)
			require.NotNil(t, member.SortedBlock)
			*member.SortedBlock = true
			rows, tested, ok := member.SelectBoth(input, []int{0, 1})
			if limit == 256 {
				require.True(t, ok)
				require.Equal(t, int(limit), tested)
				require.Contains(t, rows, int64(42))
				require.Zero(t, scan.ctr.domainProbes[0].probe.Stats().Rows)
			} else {
				require.False(t, ok)
				_, err := member.Select(input, []int{0, 1})
				require.NoError(t, err)
				require.EqualValues(t, len(keys), scan.ctr.domainProbes[0].probe.Stats().Rows)
			}
		}()
	}
}

func TestLocalDomainMaskCompositionAndCounters(t *testing.T) {
	for _, count := range []int{1, 2} {
		t.Run(fmt.Sprintf("domains=%d", count), func(t *testing.T) {
			proc := testutil.NewProcess(t)
			proc.SetMessageBoard(message.NewMessageBoard())
			t.Cleanup(proc.Free)
			input := batch.NewWithSize(1)
			input.Vecs[0] = testutil.MakeInt64Vector([]int64{1, 2, 3, 0}, []uint64{3}, proc.Mp())
			input.SetRowCount(4)
			t.Cleanup(func() { input.Clean(proc.Mp()) })
			scan := &TableScan{ctr: container{domainRows: make([]int64, 0, 4)}}
			want := []bool{true, true, true, false}
			for i := range count {
				domain, _ := runtimefilter.NewLocalDomain(types.T_int64, 1000, 1, 1, 1000000)
				t.Cleanup(domain.Close)
				source, err := domain.Begin(proc, 0, 1)
				require.NoError(t, err)
				keys := testutil.MakeInt64Vector([]int64{int64(i + 1), int64(i + 2)}, nil, proc.Mp())
				t.Cleanup(func() { keys.Free(proc.Mp()) })
				require.NoError(t, source.AddVector(proc.Ctx, keys, keys.Length()))
				source.Complete(false)
				bloom, _, err := domain.Wait(proc.Ctx)
				require.NoError(t, err)
				probe := localDomainProbeState{domain: domain, bloom: bloom, probe: domain.NewProbe(bloom), mask: make([]uint8, 4), tested: runtimefilter.LocalDomainBatchRows - 4}
				rejected := int64(0)
				for row := range 4 {
					// Scalar membership is the independent mask-consumer oracle;
					// Bloom false positives remain permitted.
					key := testutil.MakeInt64Vector([]int64{vector.MustFixedColNoTypeCheck[int64](input.Vecs[0])[row]}, nil, proc.Mp())
					member := make([]uint8, 1)
					require.True(t, bloom.TestFixedVectorInto(key, member))
					key.Free(proc.Mp())
					keep := row != 3 && member[0] == 1
					want[row] = want[row] && keep
					if !keep {
						rejected++
					}
				}
				scan.ctr.domainProbes = append(scan.ctr.domainProbes, probe)
				t.Cleanup(func() { require.Equal(t, rejected, scan.ctr.domainProbes[i].rejected) })
			}
			rows, all, err := scan.selectLocalDomains(proc, input)
			require.NoError(t, err)
			require.False(t, all)
			var expected []int64
			for row, keep := range want {
				if keep {
					expected = append(expected, int64(row))
				}
			}
			require.Equal(t, expected, rows)
			for _, p := range scan.ctr.domainProbes {
				require.EqualValues(t, runtimefilter.LocalDomainBatchRows, p.tested)
				require.True(t, p.pass, "the low-rejection transition must preserve current-batch filtering")
			}
			_, all, err = scan.selectLocalDomains(proc, input)
			require.NoError(t, err)
			require.True(t, all, "the next batch must bypass even NULL rejection")
			for _, p := range scan.ctr.domainProbes {
				require.EqualValues(t, 4, p.bypassed)
			}
		})
	}
}

func BenchmarkLocalDomainMaskConsumer(b *testing.B) {
	for _, nullable := range []bool{false, true} {
		b.Run(fmt.Sprintf("nullable=%t", nullable), func(b *testing.B) {
			proc := testutil.NewProcess(b)
			proc.SetMessageBoard(message.NewMessageBoard())
			b.Cleanup(proc.Free)
			domain, _ := runtimefilter.NewLocalDomain(types.T_int32, 1000, 1, 1, 1000000)
			b.Cleanup(domain.Close)
			source, err := domain.Begin(proc, 0, 1)
			require.NoError(b, err)
			keys := vector.NewVec(types.T_int32.ToType(), proc.Mp())
			b.Cleanup(func() { keys.Free(proc.Mp()) })
			require.NoError(b, vector.AppendFixedList(keys, []int32{1, 2}, nil, proc.Mp()))
			require.NoError(b, source.AddVector(proc.Ctx, keys, 2))
			source.Complete(false)
			bloom, _, err := domain.Wait(proc.Ctx)
			require.NoError(b, err)
			input := batch.NewWithSize(1)
			input.Vecs[0] = vector.NewVec(types.T_int32.ToType(), proc.Mp())
			b.Cleanup(func() { input.Clean(proc.Mp()) })
			const rows = runtimefilter.LocalDomainBatchRows
			for row := range rows {
				require.NoError(b, vector.AppendFixed(input.Vecs[0], int32(row%4), nullable && row%7 == 0, proc.Mp()))
			}
			input.SetRowCount(rows)
			scan := &TableScan{ctr: container{domainRows: make([]int64, 0, rows), domainProbes: []localDomainProbeState{{domain: domain, bloom: bloom, probe: domain.NewProbe(bloom), mask: make([]uint8, rows)}}}}
			b.ReportAllocs()
			b.ResetTimer()
			for range b.N {
				if _, _, err := scan.selectLocalDomains(proc, input); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

// A target bound to a preferred domain and to its fallback is filtered by
// exactly one of them: the fallback whenever the preferred domain has no
// filter for it, whether it was refused its memory or its build gave up.
func TestLocalDomainProbeFallsBackWhenPreferredHasNoFilter(t *testing.T) {
	const ndv = 1e6
	keys := func(t *testing.T, proc *process.Process, n int) *vector.Vector {
		vec := vector.NewVec(types.T_int64.ToType(), proc.Mp())
		t.Cleanup(func() { vec.Free(proc.Mp()) })
		for i := range n {
			require.NoError(t, vector.AppendFixed(vec, int64(i), false, proc.Mp()))
		}
		return vec
	}
	for _, tc := range []struct {
		name     string
		capacity uint64
		// build feeds the preferred domain's source, if it was admitted.
		build    func(*testing.T, *process.Process, *runtimefilter.LocalDomainSource)
		fallback bool
	}{
		{name: "the preferred domain filters", capacity: 64 << 20,
			build: func(t *testing.T, proc *process.Process, source *runtimefilter.LocalDomainSource) {
				require.NoError(t, source.AddVector(proc.Ctx, keys(t, proc, 100), 100))
				source.Complete(false)
			}},
		{name: "the preferred domain is refused its memory", capacity: 40 << 20, fallback: true},
		// The build passes too many keys for the target, as a build with many
		// duplicates does: the shared domain's distinct keys still filter.
		{name: "the preferred domain gives up as unprofitable", capacity: 64 << 20, fallback: true,
			build: func(t *testing.T, proc *process.Process, source *runtimefilter.LocalDomainSource) {
				vec := keys(t, proc, runtimefilter.LocalDomainBatchRows)
				for range int(ndv*runtimefilter.ScanDomainMaxPass)/runtimefilter.LocalDomainBatchRows + 1 {
					require.NoError(t, source.AddVector(proc.Ctx, vec, vec.Length()))
				}
				source.Complete(false)
			}},
		{name: "the preferred domain's source ends early", capacity: 64 << 20, fallback: true,
			build: func(_ *testing.T, _ *process.Process, source *runtimefilter.LocalDomainSource) {
				source.Complete(true)
			}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			proc := testutil.NewProcess(t)
			proc.SetMessageBoard(message.NewMessageBoard())
			t.Cleanup(proc.Free)
			g, err := process.MustNewExecutionResourceBudget(tc.capacity, tc.capacity).OpenGeneration(1)
			require.NoError(t, err)
			t.Cleanup(g.Close)
			require.NoError(t, proc.SetExecutionResourceBudgetForTesting(g))
			shared, _ := runtimefilter.NewLocalDomain(types.T_int64, 20e6, 1, 2, ndv)
			build, _ := runtimefilter.NewLocalDomain(types.T_int64, 10e6, 1, 1, ndv)
			t.Cleanup(shared.Close)
			t.Cleanup(build.Close)
			runtimefilter.NewLocalDomainAdmission([]*runtimefilter.LocalDomain{shared}, []*runtimefilter.LocalDomain{build})

			scan := &TableScan{Attrs: []string{"key"}, Types: []plan.Type{{Id: int32(types.T_int64)}}}
			scan.LocalDomainProbes = []runtimefilter.LocalDomainBinding{
				{Domain: shared, Column: "key", ProbeNDV: ndv, Unless: build},
				{Domain: build, Column: "key", ProbeNDV: ndv},
			}
			require.NoError(t, scan.prepareLocalDomains(proc))

			// The shared domain's source runs for its other target either way.
			sharedSource, err := shared.Begin(proc, 0, 1)
			require.NoError(t, err)
			require.NoError(t, sharedSource.AddVector(proc.Ctx, keys(t, proc, 100), 100))
			sharedSource.Complete(false)
			buildSource, err := build.Begin(proc, 0, 1)
			require.NoError(t, err)
			if tc.build != nil {
				require.True(t, build.Enabled())
				tc.build(t, proc, buildSource)
			} else {
				require.True(t, build.AdmissionRefused())
				buildSource.Complete(true)
			}

			scan.resetAnalyzer()
			require.NoError(t, scan.waitLocalDomains(proc))
			var active []*runtimefilter.LocalDomain
			for i := range scan.ctr.domainProbes {
				p := &scan.ctr.domainProbes[i]
				if !p.pass && !scan.localDomainStandby(p) {
					require.NotNil(t, p.bloom)
					active = append(active, p.domain)
				}
			}
			want := build
			if tc.fallback {
				want = shared
			}
			require.Equal(t, []*runtimefilter.LocalDomain{want}, active, "the target is filtered exactly once")
			require.False(t, scan.ctr.domainEmpty)
		})
	}
}

// The two domains of a target are not known to hold nested key sets: when the
// preferred filter switches itself off for rejecting too few rows, the
// fallback takes over and may still reject.
func TestLocalDomainFallbackTakesOverWhenPreferredStopsFiltering(t *testing.T) {
	const ndv, rows = 1e6, runtimefilter.LocalDomainBatchRows
	proc := testutil.NewProcess(t)
	proc.SetMessageBoard(message.NewMessageBoard())
	t.Cleanup(proc.Free)
	keys := func(n int) *vector.Vector {
		vec := vector.NewVec(types.T_int64.ToType(), proc.Mp())
		for i := range n {
			require.NoError(t, vector.AppendFixed(vec, int64(i), false, proc.Mp()))
		}
		return vec
	}
	shared, _ := runtimefilter.NewLocalDomain(types.T_int64, 1000, 1, 2, ndv)
	// Sized for the keys it gets: a filter far over its size turns PASS when
	// its build completes, before any scan probes it.
	build, _ := runtimefilter.NewLocalDomain(types.T_int64, rows, 1, 1, ndv)
	t.Cleanup(shared.Close)
	t.Cleanup(build.Close)
	runtimefilter.NewLocalDomainAdmission([]*runtimefilter.LocalDomain{shared}, []*runtimefilter.LocalDomain{build})

	scan := &TableScan{Attrs: []string{"key"}, Types: []plan.Type{{Id: int32(types.T_int64)}}}
	scan.LocalDomainProbes = []runtimefilter.LocalDomainBinding{
		{Domain: shared, Column: "key", ProbeNDV: ndv, Unless: build},
		{Domain: build, Column: "key", ProbeNDV: ndv},
	}
	require.NoError(t, scan.prepareLocalDomains(proc))
	// The build passes every key of the target; the shared source passes ten.
	for domain, n := range map[*runtimefilter.LocalDomain]int{shared: 10, build: rows} {
		source, err := domain.Begin(proc, 0, 1)
		require.NoError(t, err)
		vec := keys(n)
		require.NoError(t, source.AddVector(proc.Ctx, vec, n))
		vec.Free(proc.Mp())
		source.Complete(false)
	}
	scan.resetAnalyzer()
	require.NoError(t, scan.waitLocalDomains(proc))
	fallback, preferred := &scan.ctr.domainProbes[0], &scan.ctr.domainProbes[1]
	require.NotNil(t, fallback.bloom, "the fallback's filter is ready before the scan needs it")

	input := batch.NewWithSize(1)
	input.Vecs[0] = keys(rows)
	input.SetRowCount(rows)
	t.Cleanup(func() { input.Clean(proc.Mp()) })

	_, all, err := scan.selectLocalDomains(proc, input)
	require.NoError(t, err)
	require.True(t, all)
	require.True(t, preferred.pass, "the preferred filter rejected nothing")
	require.Zero(t, fallback.tested+fallback.bypassed, "the fallback stands by while the preferred filter runs")

	for range 2 {
		selected, all, err := scan.selectLocalDomains(proc, input)
		require.NoError(t, err)
		require.False(t, all)
		require.Subset(t, selected, []int64{0, 1, 2, 3, 4, 5, 6, 7, 8, 9})
		require.Less(t, len(selected), rows/10)
	}
	require.False(t, fallback.pass)
	require.EqualValues(t, 2*rows, fallback.tested)
	require.EqualValues(t, rows, preferred.tested)
	require.EqualValues(t, 2*rows, preferred.bypassed)
}

// What a scan worker allocates per domain beside its mask and row list, with
// its slot in the domain's list of probes, fits the 256 bytes reserved for it.
func TestLocalDomainProbeStateFitsItsReservation(t *testing.T) {
	require.LessOrEqual(t, reflect.TypeFor[localDomainProbeState]().Size()+reflect.TypeFor[runtimefilter.LocalDomainProbe]().Size()+8, uintptr(256))
}
