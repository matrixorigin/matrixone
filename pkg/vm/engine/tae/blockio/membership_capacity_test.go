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

package blockio

import (
	"context"
	"strings"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/fileservice"
	"github.com/matrixorigin/matrixone/pkg/objectio"
	"github.com/matrixorigin/matrixone/pkg/objectio/ioutil"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/pb/timestamp"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/matrixorigin/matrixone/pkg/vm/engine"
	"github.com/stretchr/testify/require"
)

type membershipVisibilityTestSource struct {
	blockReadTestDataSource
	lookups int
}

func (s *membershipVisibilityTestSource) GetTombstones(ctx context.Context, id *objectio.Blockid) (objectio.Bitmap, error) {
	s.lookups++
	return s.blockReadTestDataSource.GetTombstones(ctx, id)
}

func TestMembershipMetadataRefusalRunsBorrowedPredicate(t *testing.T) {
	ctx := context.Background()
	fs := testutil.NewSharedFS()
	mp := mpool.MustNewZero()
	t.Cleanup(func() { require.Zero(t, mp.CurrNB()) })
	types_ := []types.Type{types.T_int32.ToType(), types.T_text.ToType()}
	input := batch.NewWithSize(2)
	t.Cleanup(func() { input.Clean(mp) })
	for i := range input.Vecs {
		input.Vecs[i] = vector.NewVec(types_[i], mp)
	}
	for row := range 8 {
		require.NoError(t, vector.AppendFixed(input.Vecs[0], int32(row), false, mp))
		require.NoError(t, vector.AppendBytes(input.Vecs[1], []byte(strings.Repeat("x", 4096)), row == 6, mp))
	}
	input.SetRowCount(8)
	writer := ioutil.ConstructWriter(0, []uint16{0, 1}, -1, false, false, fs)
	_, err := writer.WriteBatch(input)
	require.NoError(t, err)
	_, _, err = writer.Sync(ctx)
	require.NoError(t, err)
	stats := writer.GetObjectStats()
	info := stats.ConstructBlockInfo(0)
	registry, err := mpool.NewAllocationAccountRegistry(1, 128)
	require.NoError(t, err)
	// Null bitmaps are not charged to allocation accounts, so the optional
	// refusal comes from the selected two-row map (16 bytes), which does not
	// fit; a temporary wide-value copy cannot fit either.
	account, err := registry.Open(8)
	require.NoError(t, err)
	t.Cleanup(func() {
		require.Zero(t, account.Snapshot().Used)
		_, _, err := registry.CompleteTerminal(account)
		require.NoError(t, err)
	})
	allocation, err := mp.WithAccount(account, mpool.AllocationOwnerSelection, 1, mpool.AllocationCapacityClassDefault)
	require.NoError(t, err)
	output := batch.NewWithSize(2)
	for i := range output.Vecs {
		output.Vecs[i] = vector.NewVec(types_[i], mp)
	}
	original := append([]*vector.Vector(nil), output.Vecs...)
	request := &engine.ReaderFilterRequest{
		OutputAllocation: allocation,
		ColumnUses:       []engine.ReaderColumnUse{engine.ReaderColumnOwned, engine.ReaderColumnOwned},
		Membership: &engine.ReaderMembershipFilter{
			Columns: []int{0}, PredicateColumns: []int{1}, PredicatesTotal: true,
			ColumnUses: []engine.ReaderColumnUse{engine.ReaderColumnOwned, engine.ReaderColumnUnused},
		},
	}
	request.Apply = func(*batch.Batch, []int) (engine.ReaderFilterResult, error) {
		t.Fatal("borrowed selection must not use the mutating Apply callback")
		return engine.ReaderFilterResult{}, nil
	}
	cache := batch.NewWithVectors(4)
	t.Cleanup(func() { request.FreeMembership(mp); output.Clean(mp); cache.FreeColumns(mp) })
	memberCalls, predicateCalls := 0, 0
	request.Membership.Select = func(bat *batch.Batch, _ []int) (engine.ReaderFilterResult, error) {
		memberCalls++
		require.Equal(t, 8, bat.RowCount())
		require.Zero(t, account.Snapshot().Used, "identity inputs need no row map")
		return engine.ReaderFilterResult{Sels: []int64{0, 6}}, nil
	}
	request.Select = func(bat *batch.Batch, columns []int) (engine.ReaderFilterResult, error) {
		predicateCalls++
		require.True(t, request.Membership.Bypass)
		require.Zero(t, account.Snapshot().Used, "optional row maps must be released before predicate evaluation")
		require.Equal(t, []int{1}, columns)
		require.Equal(t, 8, bat.RowCount(), "refusal preserves the ordinary full-domain predicate route")
		require.NotSame(t, original[1], bat.Vecs[1], "evaluate the borrowed cache input, not a copied temporary")
		require.True(t, bat.Vecs[1].IsNull(6))
		return engine.ReaderFilterResult{}, nil
	}
	_, err = BlockDataReadWithFilter(ctx, &info, &blockReadTestDataSource{}, []uint16{0, 1}, types_, -1,
		timestamp.Timestamp{}, nil, nil, objectio.BlockReadFilter{}, nil, fileservice.Policy(0), "membership-capacity", output, cache, mp, fs, []int{0, 1}, request)
	require.NoError(t, err)
	require.Equal(t, 1, memberCalls)
	require.Equal(t, 1, predicateCalls)
	require.Zero(t, output.RowCount())
	for i, v := range output.Vecs {
		require.Same(t, original[i], v)
		require.False(t, v.IsReadOnly())
	}
	require.Equal(t, []engine.ReaderColumnUse{engine.ReaderColumnOwned, engine.ReaderColumnOwned}, request.ColumnUses)
}

func TestMembershipScratchDoesNotStarveOutput(t *testing.T) {
	ctx := context.Background()
	fs := testutil.NewSharedFS()
	mp := mpool.MustNewZero()
	t.Cleanup(func() { require.Zero(t, mp.CurrNB()) })
	proc := testutil.NewProcessWithOwnedMPool(t, "", mp)
	t.Cleanup(proc.Free)
	typs := []types.Type{types.T_int32.ToType(), types.T_int32.ToType()}
	input := batch.NewWithTypes(typs, mp)
	t.Cleanup(func() { input.Clean(mp) })
	for row := range 8 {
		for col, v := range input.Vecs {
			require.NoError(t, vector.AppendFixed(v, int32(row+100*col), false, mp))
		}
	}
	input.SetRowCount(8)
	writer := ioutil.ConstructWriter(0, []uint16{0, 1}, -1, false, false, fs)
	_, err := writer.WriteBatch(input)
	require.NoError(t, err)
	_, _, err = writer.Sync(ctx)
	require.NoError(t, err)
	stats := writer.GetObjectStats()
	info := stats.ConstructBlockInfo(0)
	for _, tc := range []struct {
		name           string
		limit          uint64
		selective      bool
		bypass         bool
		predicateError bool
		realPredicate  bool
		ordinary       bool
		tombstone      bool
		exact          bool
		retained       bool
		sourceError    bool
		// stagedPressure: copying the member rows for the predicates already
		// exceeds the budget, so the staged predicate call never happens.
		stagedPressure bool
		combined       bool
		// noPredicate: the membership is the scan's only filter.
		noPredicate bool
	}{
		{name: "identity", limit: 128},
		// The scratch keeps its predicate view (32 bytes here) for the
		// scan, as it keeps its row map, so the output fits in 160 bytes.
		{name: "selective output fits", limit: 160, selective: true},
		{name: "early output pressure", limit: 64, selective: true, bypass: true, stagedPressure: true},
		{name: "late output pressure", limit: 96, selective: true, bypass: true},
		{name: "no predicate", limit: 160, selective: true, noPredicate: true},
		{name: "no predicate, output pressure", limit: 64, selective: true, bypass: true, noPredicate: true},
		{name: "predicate first releases old scratch before retry", limit: 128, bypass: true, retained: true, combined: true, stagedPressure: true},
		{name: "predicate first source error", limit: 128, combined: true, sourceError: true},
		{name: "callback capacity error", limit: 128, predicateError: true},
		{name: "real predicate result pressure", limit: 64, selective: true, bypass: true, realPredicate: true, stagedPressure: true},
		{name: "generic ordinary fallback", limit: 128, ordinary: true},
		{name: "tombstoned ordinary fallback", limit: 128, ordinary: true, tombstone: true},
		{name: "total tombstoned visibility once", limit: 128, tombstone: true},
		{name: "native exact ordinary fallback", limit: 128, ordinary: true, exact: true},
		{name: "ordinary releases retained scratch", limit: 128, ordinary: true, retained: true},
		{name: "ordinary callback capacity error", limit: 128, ordinary: true, predicateError: true},
		{name: "ordinary source error", limit: 128, ordinary: true, sourceError: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			for _, enabled := range []bool{false, true} {
				registry, err := mpool.NewAllocationAccountRegistry(1, 128)
				require.NoError(t, err)
				account, err := registry.Open(tc.limit)
				require.NoError(t, err)
				t.Cleanup(func() {
					require.Zero(t, account.Snapshot().Used)
					_, _, err := registry.CompleteTerminal(account)
					require.NoError(t, err)
				})
				allocation, err := mp.WithAccount(account, mpool.AllocationOwnerSelection, 1, mpool.AllocationCapacityClassDefault)
				require.NoError(t, err)
				output := batch.NewWithTypes(typs, allocation)
				t.Cleanup(func() { freeTestBatchWithOwnPools(output) })
				original := append([]*vector.Vector(nil), output.Vecs...)
				request := &engine.ReaderFilterRequest{
					OutputAllocation: allocation,
					ColumnUses:       []engine.ReaderColumnUse{engine.ReaderColumnOwned, engine.ReaderColumnOwned},
				}
				if tc.exact {
					request.Exact = objectio.NewExactScanState(objectio.NewExactScanFilter([]objectio.ExactScanPredicate{{Column: 0, Type: typs[0], Op: objectio.ExactScanGE, Value: 0}}))
					t.Cleanup(request.Exact.Close)
				}
				request.Apply = func(*batch.Batch, []int) (engine.ReaderFilterResult, error) {
					t.Fatal("scoped reads must use the borrowed Select route")
					return engine.ReaderFilterResult{}, nil
				}
				cache := batch.NewWithVectors(4)
				t.Cleanup(func() { request.FreeMembership(mp); cache.FreeColumns(mp) })
				memberCalls, predicateCalls := 0, 0
				var memberUsed uint64
				var evaluate func(*batch.Batch, []int) (engine.ReaderFilterResult, error)
				if tc.realPredicate {
					fn, err := function.GetFunctionByName(proc.Ctx, "isnull", []types.Type{typs[0]})
					require.NoError(t, err)
					exprs, err := colexec.NewExpressionExecutorsFromPlanExpressionsWithAllocation(proc, []*plan.Expr{{
						Typ: types.T_bool.ToType().PlanType(), Expr: &plan.Expr_F{F: &plan.Function{
							Func: &plan.ObjectRef{ObjName: "isnull", Obj: fn.GetEncodedOverloadID()},
							Args: []*plan.Expr{{Typ: typs[0].PlanType(), Expr: &plan.Expr_Col{Col: &plan.ColRef{ColPos: 0}}}},
						}},
					}}, allocation)
					require.NoError(t, err)
					t.Cleanup(func() {
						for _, expr := range exprs {
							expr.Free()
						}
					})
					var scratch []int64
					evaluate = func(bat *batch.Batch, _ []int) (engine.ReaderFilterResult, error) {
						value, err := exprs[0].Eval(proc, []*batch.Batch{bat}, nil)
						if err != nil {
							return engine.ReaderFilterResult{}, err
						}
						keep := vector.GenerateFunctionFixedTypeParameter[bool](value)
						scratch = scratch[:0]
						for row := 0; row < bat.RowCount(); row++ {
							if v, null := keep.GetValue(uint64(row)); v && !null {
								scratch = append(scratch, int64(row))
							}
						}
						if len(scratch) == bat.RowCount() {
							return engine.ReaderFilterResult{All: true}, nil
						}
						return engine.ReaderFilterResult{Sels: scratch}, nil
					}
				}
				request.Select = func(bat *batch.Batch, _ []int) (engine.ReaderFilterResult, error) {
					predicateCalls++
					if tc.combined {
						if enabled {
							require.True(t, request.Membership.Bypass)
							require.False(t, request.HoldsMembershipScratch())
						}
						return engine.ReaderFilterResult{Sels: []int64{0, 1, 2}}, nil
					}
					if evaluate != nil {
						return evaluate(bat, []int{0})
					}
					if tc.predicateError && enabled {
						return engine.ReaderFilterResult{}, mpool.ErrAllocationAccountCapacity
					}
					return engine.ReaderFilterResult{All: true}, nil
				}
				if enabled {
					request.Membership = &engine.ReaderMembershipFilter{
						Columns: []int{0}, PredicateColumns: []int{0}, PredicatesTotal: !tc.ordinary,
						Select: func(bat *batch.Batch, _ []int) (engine.ReaderFilterResult, error) {
							memberCalls++
							memberUsed = account.Snapshot().Used
							if tc.selective {
								return engine.ReaderFilterResult{Sels: []int64{0, 1, 2, 3, 4, 5, 6}}, nil
							}
							return engine.ReaderFilterResult{All: true}, nil
						},
					}
					if tc.noPredicate {
						request.Membership.PredicateColumns = []int{}
					}
					if tc.combined {
						request.Membership.SelectBoth = func(bat *batch.Batch, early []int) ([]int64, int, bool) {
							memberCalls++
							require.Equal(t, 8, bat.RowCount())
							require.Equal(t, []int{0}, early)
							request.Membership.InputRows = 3
							request.Membership.OutputRows = 2
							return []int64{0, 2}, 3, true
						}
					}
					if tc.retained {
						scratch, err := request.MembershipScratch(len(typs), allocation)
						require.NoError(t, err)
						require.NoError(t, scratch.Physical.PreExtend(16, scratch.Physical.MPool()))
					}
				}
				ds := &membershipVisibilityTestSource{}
				if tc.sourceError {
					ds.err = context.Canceled
				}
				if tc.tombstone {
					ds.deleted = []uint64{6}
				}
				early := []int{0}
				if tc.exact {
					// The exact loader takes only a schedule that loads
					// every column up front, as the table scan sends it.
					early = []int{0, 1}
				}
				_, err = BlockDataReadWithFilter(ctx, &info, ds, []uint16{0, 1}, typs, -1,
					timestamp.Timestamp{}, nil, nil, objectio.BlockReadFilter{}, nil, fileservice.Policy(0), "membership-output-capacity", output, cache, mp, fs, early, request)
				require.Equal(t, 1, ds.lookups, "ordinary visibility must be reused by membership admission")
				if tc.sourceError {
					require.ErrorIs(t, err, context.Canceled)
					require.Zero(t, memberCalls)
					require.Zero(t, predicateCalls)
					continue
				}
				if enabled && tc.predicateError {
					require.ErrorIs(t, err, mpool.ErrAllocationAccountCapacity)
					require.Equal(t, 1, predicateCalls)
					require.False(t, request.Membership.Bypass)
					continue
				}
				require.NoError(t, err, "membership=%v", enabled)
				wantRows, wantCalls := 8, 1
				if tc.combined {
					wantRows = 3
					if enabled {
						require.EqualValues(t, 3, request.Membership.OutputRows, "restore only the row rejected by membership")
					}
				}
				if tc.realPredicate {
					wantRows = 0
				}
				if tc.tombstone {
					wantRows--
				}
				if tc.exact {
					wantCalls = 0
				}
				if enabled {
					wantMember := 1
					if tc.ordinary || tc.tombstone || tc.exact {
						wantMember = 0
					}
					require.Equal(t, wantMember, memberCalls)
					require.Zero(t, memberUsed, "identity inputs must not reserve optional row maps")
					require.Equal(t, tc.bypass, request.Membership.Bypass)
					if tc.bypass {
						if !tc.stagedPressure {
							wantCalls++
						}
					} else if tc.selective {
						wantRows--
					}
				}
				require.Equal(t, wantCalls, predicateCalls)
				require.Equal(t, wantRows, output.RowCount())
				for col, v := range output.Vecs {
					require.Same(t, original[col], v)
					require.False(t, v.IsReadOnly())
					for row := range wantRows {
						physical := row
						if tc.tombstone && row >= 6 {
							physical++
						}
						require.Equal(t, int32(physical+100*col), vector.GetFixedAtNoTypeCheck[int32](v, row))
					}
				}
			}
		})
	}
}

// A block that a membership-only request does not read through its stage must
// fit in the memory of a plain read, whatever the stage did before.
func TestMembershipOnlyDeclineKeepsPlainReadCapacity(t *testing.T) {
	const rows, small, large = 8, 64, 3 << 20 / 8
	ctx := context.Background()
	fs := testutil.NewSharedFS()
	setup := mpool.MustNewZero()
	typs := []types.Type{types.T_int32.ToType(), types.T_text.ToType(), types.T_text.ToType()}
	seqnums := []uint16{0, 1, 2}
	store := func(first, second int) objectio.BlockInfo {
		input := batch.NewWithTypes(typs, setup)
		defer input.Clean(setup)
		for row := range rows {
			require.NoError(t, vector.AppendFixed(input.Vecs[0], int32(row), false, setup))
			require.NoError(t, vector.AppendBytes(input.Vecs[1], []byte(strings.Repeat("a", first)), false, setup))
			require.NoError(t, vector.AppendBytes(input.Vecs[2], []byte(strings.Repeat("b", second)), false, setup))
		}
		input.SetRowCount(rows)
		writer := ioutil.ConstructWriter(0, seqnums, -1, false, false, fs)
		_, err := writer.WriteBatch(input)
		require.NoError(t, err)
		_, _, err = writer.Sync(ctx)
		require.NoError(t, err)
		stats := writer.GetObjectStats()
		return stats.ConstructBlockInfo(0)
	}
	type block struct {
		first, second int
		declined      bool
	}
	for _, tc := range []struct {
		name   string
		blocks []block
	}{
		// The stage keeps the second column's memory from the first block on;
		// a plain read would have dropped it at the second.
		{"rows gathered earlier", []block{{small, large, false}, {small, small, false}, {large, small, true}}},
		{"consecutive declined blocks", []block{{large, small, true}, {large + large/8, small, true}}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			infos := make([]objectio.BlockInfo, len(tc.blocks))
			for i, b := range tc.blocks {
				infos[i] = store(b.first, b.second)
			}
			for _, plain := range []bool{true, false} {
				mp, err := mpool.NewMPool("membership_only", 5<<20, mpool.NoFixed)
				require.NoError(t, err)
				output, cache := batch.NewWithTypes(typs, mp), batch.NewWithVectors(4)
				handled := 0
				request := &engine.ReaderFilterRequest{
					OutputAllocation: mp,
					ColumnUses:       []engine.ReaderColumnUse{engine.ReaderColumnOwned, engine.ReaderColumnOwned, engine.ReaderColumnOwned},
					Apply: func(*batch.Batch, []int) (engine.ReaderFilterResult, error) {
						t.Fatal("a scan without filters has nothing to apply")
						return engine.ReaderFilterResult{}, nil
					},
					Select: func(*batch.Batch, []int) (engine.ReaderFilterResult, error) {
						return engine.ReaderFilterResult{All: true}, nil
					},
					Membership: &engine.ReaderMembershipFilter{
						Columns: []int{0}, PredicateColumns: []int{}, PredicatesTotal: true,
						Select: func(*batch.Batch, []int) (engine.ReaderFilterResult, error) {
							handled++
							return engine.ReaderFilterResult{Sels: []int64{0, 1, 2, 3, 4, 5, 6}}, nil
						},
					},
				}
				staged := 0
				for i, b := range tc.blocks {
					output.CleanOnlyData()
					want := rows
					if plain {
						err = BlockDataRead(ctx, &infos[i], &blockReadTestDataSource{}, seqnums, typs, -1, timestamp.Timestamp{}, nil, nil,
							objectio.BlockReadFilter{}, nil, fileservice.Policy(0), "membership-only", output, cache, mp, fs)
					} else {
						request.Membership.Bypass = b.declined
						if !b.declined {
							staged++
							want--
						}
						_, err = BlockDataReadWithFilter(ctx, &infos[i], &blockReadTestDataSource{}, seqnums, typs, -1, timestamp.Timestamp{}, nil, nil,
							objectio.BlockReadFilter{}, nil, fileservice.Policy(0), "membership-only", output, cache, mp, fs, []int{0, 1, 2}, request)
					}
					require.NoError(t, err, "plain=%v block %d", plain, i)
					require.Equal(t, want, output.RowCount())
					require.Len(t, output.Vecs[1].GetBytesAt(want-1), b.first)
					require.Len(t, output.Vecs[2].GetBytesAt(want-1), b.second)
				}
				require.Equal(t, staged, handled)
				request.FreeMembership(mp)
				output.Clean(mp)
				cache.FreeColumns(mp)
				require.Zero(t, mp.CurrNB())
				mpool.DeleteMPool(mp)
			}
		})
	}
	require.Zero(t, setup.CurrNB())
}

// A block with deleted rows is read plainly. With every column already read,
// the reader must not allocate anything after the deleted rows are removed:
// the scan gets exactly the plain read's peak and must finish in it.
func TestMembershipOnlyDeletedRowsKeepPlainReadPeak(t *testing.T) {
	const rows, size = 8192, 256
	ctx := context.Background()
	fs := testutil.NewSharedFS()
	setup := mpool.MustNewZero()
	typs := []types.Type{types.T_int32.ToType(), types.T_text.ToType()}
	seqnums := []uint16{0, 1}
	input := batch.NewWithTypes(typs, setup)
	for row := range rows {
		require.NoError(t, vector.AppendFixed(input.Vecs[0], int32(row), false, setup))
		require.NoError(t, vector.AppendBytes(input.Vecs[1], []byte(strings.Repeat(string(rune('a'+row%26)), size)), false, setup))
	}
	input.SetRowCount(rows)
	writer := ioutil.ConstructWriter(0, seqnums, -1, false, false, fs)
	_, err := writer.WriteBatch(input)
	require.NoError(t, err)
	_, _, err = writer.Sync(ctx)
	require.NoError(t, err)
	stats := writer.GetObjectStats()
	info := stats.ConstructBlockInfo(0)
	input.Clean(setup)
	require.Zero(t, setup.CurrNB())

	source := &blockReadTestDataSource{deleted: []uint64{0, 7, rows - 1}}
	read := func(plain bool, capacity int64) (keys []int32, texts []string, peak int64) {
		mp, err := mpool.NewMPool("membership_only_deletes", capacity, mpool.NoFixed)
		require.NoError(t, err)
		defer mpool.DeleteMPool(mp)
		output, cache := batch.NewWithTypes(typs, mp), batch.NewWithVectors(len(typs)+1)
		request := &engine.ReaderFilterRequest{
			OutputAllocation: mp,
			ColumnUses:       []engine.ReaderColumnUse{engine.ReaderColumnOwned, engine.ReaderColumnOwned},
			Apply: func(*batch.Batch, []int) (engine.ReaderFilterResult, error) {
				t.Fatal("a scan without filters has nothing to apply")
				return engine.ReaderFilterResult{}, nil
			},
			Select: func(*batch.Batch, []int) (engine.ReaderFilterResult, error) {
				return engine.ReaderFilterResult{All: true}, nil
			},
			Membership: &engine.ReaderMembershipFilter{
				Columns: []int{0}, PredicateColumns: []int{}, PredicatesTotal: true,
				Select: func(*batch.Batch, []int) (engine.ReaderFilterResult, error) {
					t.Fatal("a block with deleted rows is read plainly")
					return engine.ReaderFilterResult{}, nil
				},
			},
		}
		if plain {
			err = BlockDataRead(ctx, &info, source, seqnums, typs, -1, timestamp.Timestamp{}, nil, nil,
				objectio.BlockReadFilter{}, nil, fileservice.Policy(0), "membership-only", output, cache, mp, fs)
		} else {
			var live int
			live, err = BlockDataReadWithFilter(ctx, &info, source, seqnums, typs, -1, timestamp.Timestamp{}, nil, nil,
				objectio.BlockReadFilter{}, nil, fileservice.Policy(0), "membership-only", output, cache, mp, fs, []int{0, 1}, request)
			require.Equal(t, rows-3, live)
		}
		require.NoError(t, err, "plain=%v capacity %d", plain, capacity)
		require.Equal(t, rows-3, output.Vecs[0].Length())
		for row := range rows - 3 {
			keys = append(keys, vector.GetFixedAtNoTypeCheck[int32](output.Vecs[0], row))
			texts = append(texts, output.Vecs[1].GetStringAt(row))
		}
		peak = mp.Stats().HighWaterMark.Load()
		request.FreeMembership(mp)
		output.Clean(mp)
		cache.FreeColumns(mp)
		require.Zero(t, mp.CurrNB())
		return keys, texts, peak
	}
	_, _, peak := read(true, 64<<20)
	require.Greater(t, peak, int64(1<<20))
	wantKeys, wantTexts, _ := read(true, peak)
	keys, texts, got := read(false, peak)
	require.Equal(t, wantKeys, keys)
	require.Equal(t, wantTexts, texts)
	require.Equal(t, peak, got)
}

// The rows gathered from earlier blocks are freed with the pool the reader
// resolved, so that a column of another owner is detected.
func TestDeclineMembershipChecksOutputOwner(t *testing.T) {
	typs := []types.Type{types.T_int32.ToType(), types.T_text.ToType()}
	gather := func(t *testing.T, mp *mpool.MPool, pools ...*mpool.MPool) (*engine.ReaderFilterRequest, *batch.Batch) {
		request := &engine.ReaderFilterRequest{Membership: &engine.ReaderMembershipFilter{Columns: []int{0}, PredicateColumns: []int{}}}
		_, err := request.MembershipScratch(len(typs), mp)
		require.NoError(t, err)
		output := batch.NewWithVectors(len(typs))
		for i, typ := range typs {
			output.Vecs[i] = vector.NewVec(typ, pools[i])
			if typ.IsVarlen() {
				err = vector.AppendBytes(output.Vecs[i], []byte(strings.Repeat("x", 100)), false, pools[i])
			} else {
				err = vector.AppendFixed(output.Vecs[i], int32(1), false, pools[i])
			}
			require.NoError(t, err)
		}
		output.SetRowCount(1)
		return request, output
	}

	t.Run("reader pool", func(t *testing.T) {
		mp := mpool.MustNewZero()
		request, output := gather(t, mp, mp, mp)
		require.Positive(t, mp.CurrNB())
		declineMembership(request, output, mp)
		require.Zero(t, mp.CurrNB())
		require.Zero(t, output.RowCount())
		require.False(t, request.HoldsMembershipScratch())
	})
	t.Run("foreign pool", func(t *testing.T) {
		mp, foreign := mpool.MustNewZero(), mpool.MustNewZero()
		request, output := gather(t, mp, mp, foreign)
		held := foreign.CurrNB()
		require.Panics(t, func() { declineMembership(request, output, mp) })
		require.Equal(t, held, foreign.CurrNB(), "the foreign column must not be freed")
		output.Vecs[1].Free(foreign)
		request.FreeMembership(mp)
		require.Zero(t, mp.CurrNB())
		require.Zero(t, foreign.CurrNB())
	})
}
