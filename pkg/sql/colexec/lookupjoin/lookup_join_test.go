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

package lookupjoin

import (
	"bytes"
	"context"
	"slices"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/hashbuild"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/hashjoin"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/table_scan"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/matrixorigin/matrixone/pkg/vm"
	"github.com/matrixorigin/matrixone/pkg/vm/engine"
	"github.com/matrixorigin/matrixone/pkg/vm/message"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
	"github.com/stretchr/testify/require"
)

const nullKey = int64(-1)

// roundSource stands for the recursive scan: it returns the batches of each
// round and the end-of-round batch, and reuses one batch for all of them.
type roundSource struct {
	vm.OperatorBase
	rounds [][][]int64
	round  int
	next   int
	out    *batch.Batch
	// unmarked ends the input after the last batch, without an end-of-round batch.
	unmarked, ended bool
}

func (s *roundSource) GetOperatorBase() *vm.OperatorBase { return &s.OperatorBase }
func (s *roundSource) OpType() vm.OpType                 { return vm.MergeRecursive }
func (s *roundSource) String(buf *bytes.Buffer)          { buf.WriteString("rounds") }
func (s *roundSource) Release()                          {}
func (s *roundSource) Prepare(*process.Process) error {
	s.OpAnalyzer = process.NewAnalyzer(0, false, false, "rounds")
	return nil
}
func (s *roundSource) Reset(proc *process.Process, _ bool, _ error) {
	if s.out != nil {
		s.out.Clean(proc.Mp())
	}
	s.out, s.round, s.next, s.ended = nil, 0, 0, false
}
func (s *roundSource) Free(proc *process.Process, failed bool, err error) { s.Reset(proc, failed, err) }
func (s *roundSource) Call(proc *process.Process) (vm.CallResult, error) {
	if s.ended {
		return vm.CancelResult, moerr.NewInternalErrorNoCtx("called after the end")
	}
	if s.round == len(s.rounds) || s.unmarked && s.round == len(s.rounds)-1 && s.next == len(s.rounds[s.round]) {
		s.ended = true
		return vm.CancelResult, nil
	}
	if s.next == len(s.rounds[s.round]) {
		s.round, s.next = s.round+1, 0
		marker := batch.NewWithSize(0)
		marker.SetLast()
		return vm.CallResult{Batch: marker, Status: vm.ExecNext}, nil
	}
	if s.out == nil {
		s.out = batch.NewWithSize(1)
		s.out.Vecs[0] = vector.NewVec(types.T_int64.ToType(), proc.Mp())
	}
	s.out.CleanOnlyData()
	keys := s.rounds[s.round][s.next]
	s.next++
	for _, key := range keys {
		if err := vector.AppendFixed(s.out.Vecs[0], key, key == nullKey, proc.Mp()); err != nil {
			return vm.CancelResult, err
		}
	}
	s.out.SetRowCount(len(keys))
	return vm.CallResult{Batch: s.out, Status: vm.ExecNext}, nil
}

// tableReader returns the rows (key, key*10) of keys in one batch.
type tableReader struct {
	engine.Reader
	keys []int64
	done bool
}

func (r *tableReader) Close() error { return nil }
func (r *tableReader) Read(_ context.Context, _ []string, _ *plan.Expr, mp *mpool.MPool, out *batch.Batch) (bool, error) {
	if r.done || len(r.keys) == 0 {
		return true, nil
	}
	r.done = true
	for _, key := range r.keys {
		if err := vector.AppendFixed(out.Vecs[0], key, false, mp); err != nil {
			return false, err
		}
		if err := vector.AppendFixed(out.Vecs[1], key*10, false, mp); err != nil {
			return false, err
		}
	}
	out.SetRowCount(len(r.keys))
	return false, nil
}

type fixture struct {
	op      *LookupJoin
	source  *roundSource
	opened  [][]int64 // the keys of every open; nil is the whole table
	fanout  int       // rows of every key, one if not set
	openErr error
	// endOfRound is called at every end-of-round batch.
	endOfRound func()
}

// newFixture joins rounds with a table of the keys 0..99 in ten blocks.
func newFixture(t *testing.T, rounds [][][]int64) *fixture {
	col := func(rel int32) *plan.Expr {
		return &plan.Expr{Typ: plan.Type{Id: int32(types.T_int64)},
			Expr: &plan.Expr_Col{Col: &plan.ColRef{RelPos: rel, Name: "k"}}}
	}
	i64 := types.T_int64.ToType()
	join := &hashjoin.HashJoin{
		JoinType: plan.Node_INNER, LeftTypes: []types.Type{i64}, RightTypes: []types.Type{i64, i64},
		ResultCols: []colexec.ResultPos{{Rel: 0, Pos: 0}, {Rel: 1, Pos: 1}},
		EqConds:    [][]*plan.Expr{{col(0)}, {col(0)}}, NumCPU: 1, IsMerger: true, JoinMapTag: 7,
	}
	build := &hashbuild.HashBuild{NeedHashMap: true, NeedBatches: true, NeedAllocateSels: true,
		Conditions: []*plan.Expr{col(0)}, JoinMapTag: 7, JoinMapRefCnt: 1}
	scan := table_scan.NewArgument().WithTypes([]plan.Type{{Id: int32(types.T_int64)}, {Id: int32(types.T_int64)}})
	f := &fixture{source: &roundSource{rounds: rounds}}
	f.op = New(f.source, join, build, scan)
	f.op.ProbeKey, f.op.TableKey = col(0), col(0)
	f.op.TableBlocks, f.op.TableRows = 10, 10*hashedFraction
	f.op.Open = func(proc *process.Process, scan *table_scan.TableScan, key *plan.Expr) (int, error) {
		if f.openErr != nil {
			return 0, f.openErr
		}
		if key == nil {
			all := make([]int64, 100)
			for i := range all {
				all[i] = int64(i)
			}
			f.opened = append(f.opened, nil)
			scan.Reader = &tableReader{keys: all}
			return 10, nil
		}
		vec := vector.NewVec(types.T_any.ToType(), proc.Mp())
		defer vec.Free(proc.Mp())
		require.NoError(t, vec.UnmarshalBinary(key.GetF().Args[1].GetVec().Data))
		keys := append([]int64{}, vector.MustFixedColNoTypeCheck[int64](vec)...)
		f.opened = append(f.opened, keys)
		if f.op.NonLeading && (f.op.ScannedBlocks()+5)*unsortedBlockFraction > f.op.TableBlocks {
			scan.RuntimeFilterExprs = []*plan.Expr{key}
			return 0, nil
		}
		var found []int64
		for _, k := range keys {
			if k < 100 {
				found = append(found, k)
			}
		}
		scan.Reader = &tableReader{keys: slices.Repeat(found, max(1, f.fanout))}
		return 5, nil
	}
	registry, err := mpool.NewAllocationAccountRegistry(1, 4096)
	require.NoError(t, err)
	account, err := registry.Open(1 << 40)
	require.NoError(t, err)
	require.NoError(t, join.SetAllocationAccount(account))
	require.NoError(t, build.SetAllocationAccount(account))
	return f
}

// run returns the joined values of every round.
func (f *fixture) run(t *testing.T, proc *process.Process) ([][]int64, error) {
	if err := vm.Prepare(f.op, proc); err != nil {
		return nil, err
	}
	rounds := [][]int64{nil}
	for {
		result, err := vm.Exec(f.op, proc)
		if err != nil {
			return nil, err
		}
		if result.Batch == nil {
			require.Empty(t, rounds[len(rounds)-1])
			return rounds[:len(rounds)-1], nil
		}
		if result.Batch.Last() {
			if f.endOfRound != nil {
				f.endOfRound()
			}
			rounds = append(rounds, nil)
			continue
		}
		last := len(rounds) - 1
		rounds[last] = append(rounds[last], vector.MustFixedColNoTypeCheck[int64](result.Batch.Vecs[1])...)
	}
}

func (f *fixture) reset(proc *process.Process, err error) {
	_ = vm.HandleAllOp(f.op, func(_, op vm.Operator) error {
		op.Reset(proc, err != nil, err)
		return nil
	})
	f.opened = nil
}

func TestLookupJoin(t *testing.T) {
	for _, tc := range []struct {
		name   string
		rounds [][][]int64
		want   [][]int64
		opened [][]int64
	}{
		{name: "each round reads its distinct keys",
			rounds: [][][]int64{{{3, 1}, {3, nullKey}}, {{4}}, {}},
			want:   [][]int64{{30, 10, 30}, {40}, nil},
			opened: [][]int64{{1, 3}, {4}}},
		{name: "rounds without keys read nothing",
			rounds: [][][]int64{{{nullKey, nullKey}}, {{}}, {{5}}, {}},
			want:   [][]int64{nil, nil, {50}, nil},
			opened: [][]int64{{5}}},
		{name: "keys without rows",
			rounds: [][][]int64{{{500}}, {{6, 600}}, {}},
			want:   [][]int64{nil, {60}, nil},
			opened: [][]int64{{500}, {6, 600}}},
		{name: "a large round builds the whole table at once",
			rounds: [][][]int64{{{1, 2}}, {{1, 2, 3, 4, 5}, {6, 7, 8, 9, 10}, {11}}, {{12}}, {{13, 700}}, {}},
			want:   [][]int64{{10, 20}, {10, 20, 30, 40, 50, 60, 70, 80, 90, 100, 110}, {120}, {130}, nil},
			opened: [][]int64{{1, 2}, nil}},
		{name: "the whole table after the lookups have read it four times",
			rounds: [][][]int64{{{1}}, {{2}}, {{3}}, {{4}}, {{5}}, {{6}}, {{7}}, {{8}}, {{9}}, {{10}}, {{11}}, {}},
			want:   [][]int64{{10}, {20}, {30}, {40}, {50}, {60}, {70}, {80}, {90}, {100}, {110}, nil},
			opened: [][]int64{{1}, {2}, {3}, {4}, {5}, {6}, {7}, {8}, nil}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			mp := mpool.MustNewZero()
			proc := testutil.NewProcessWithOwnedMPool(t, "", mp)
			proc.SetMessageBoard(message.NewMessageBoard())
			f := newFixture(t, tc.rounds)
			for range 2 { // a prepared statement runs the operator again
				got, err := f.run(t, proc)
				require.NoError(t, err)
				require.Equal(t, tc.want, got)
				require.Equal(t, tc.opened, f.opened)
				f.reset(proc, nil)
				require.EqualValues(t, 7, f.op.join.JoinMapTag)
				proc.SetMessageBoard(proc.GetMessageBoard().Reset())
			}
			_ = vm.HandleAllOp(f.op, func(_, op vm.Operator) error {
				op.Free(proc, false, nil)
				return nil
			})
			proc.Free()
			require.Zero(t, mp.CurrNB())
		})
	}
}

// The table counts as 80 rows, so the lookups may hash fewer than ten.
func TestLookupJoinStopsBeforeHashingManyRows(t *testing.T) {
	for _, tc := range []struct {
		name   string
		fanout int
		rounds [][][]int64
		want   [][]int64
		opened [][]int64
	}{
		{name: "the rows of all rounds count", fanout: 1,
			rounds: [][][]int64{{{1, 2, 3, 4}}, {{5, 6, 7, 8}}, {{9, 10}}, {{11}}, {}},
			want:   [][]int64{{10, 20, 30, 40}, {50, 60, 70, 80}, {90, 100}, {110}, nil},
			opened: [][]int64{{1, 2, 3, 4}, {5, 6, 7, 8}, nil}},
		{name: "a few keys that select many rows", fanout: 3,
			rounds: [][][]int64{{{1}}, {{2}}, {{3, 4}}, {{5}}, {}},
			want:   [][]int64{{10, 10, 10}, {20, 20, 20}, {30, 40}, {50}, nil},
			opened: [][]int64{{1}, {2}, nil}},
		{name: "duplicate keys count once", fanout: 1,
			rounds: [][][]int64{{{1, 2}}, {{3, 3, 3}, {3, 3, 3}}, {{4}}, {}},
			want:   [][]int64{{10, 20}, {30, 30, 30, 30, 30, 30}, {40}, nil},
			opened: [][]int64{{1, 2}, {3}, {4}}},
		{name: "keys without rows hash nothing", fanout: 1,
			rounds: [][][]int64{{{500, 501}}, {{1, 2, 3, 4}}, {{600, 601, 602}}, {}},
			want:   [][]int64{nil, {10, 20, 30, 40}, nil, nil},
			opened: [][]int64{{500, 501}, {1, 2, 3, 4}, {600, 601, 602}}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			mp := mpool.MustNewZero()
			proc := testutil.NewProcessWithOwnedMPool(t, "", mp)
			proc.SetMessageBoard(message.NewMessageBoard())
			f := newFixture(t, tc.rounds)
			f.fanout = tc.fanout
			for range 2 { // the counts start over when the operator runs again
				got, err := f.run(t, proc)
				require.NoError(t, err)
				require.Equal(t, tc.want, got)
				require.Equal(t, tc.opened, f.opened)
				f.reset(proc, nil)
				proc.SetMessageBoard(proc.GetMessageBoard().Reset())
			}
			_ = vm.HandleAllOp(f.op, func(_, op vm.Operator) error {
				op.Free(proc, false, nil)
				return nil
			})
			proc.Free()
			require.Zero(t, mp.CurrNB())
		})
	}
}

// The lookups copy a round's input. Once the join holds the whole table, later
// rounds must not find those copies charged to the statement's CTE memory.
func TestLookupJoinReleasesTheCacheAtTheSwitch(t *testing.T) {
	for _, tc := range []struct {
		name   string
		blocks int
		rounds [][][]int64
		want   [][]int64
		opened [][]int64
		cached []bool // whether the cache is charged at the end of each round
	}{
		{name: "the switch replays the round", blocks: 10,
			rounds: [][][]int64{{{1, 2}}, {{1, 2, 3, 4, 5}, {6, 7, 8, 9, 10}, {11}}, {{12}}, {}},
			want:   [][]int64{{10, 20}, {10, 20, 30, 40, 50, 60, 70, 80, 90, 100, 110}, {120}, nil},
			opened: [][]int64{{1, 2}, nil}, cached: []bool{true, false, false, false}},
		{name: "the switch after too many blocks", blocks: 1,
			rounds: [][][]int64{{{1, 2}}, {{3}}, {{4}}, {}},
			want:   [][]int64{{10, 20}, {30}, {40}, nil},
			opened: [][]int64{{1, 2}, nil}, cached: []bool{true, false, false, false}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			mp := mpool.MustNewZero()
			proc := testutil.NewProcessWithOwnedMPool(t, "", mp)
			proc.SetMessageBoard(message.NewMessageBoard())
			f := newFixture(t, tc.rounds)
			f.op.TableBlocks = tc.blocks
			for range 2 { // the released cache and keys are built again
				var cached []bool
				f.endOfRound = func() {
					_, used, _ := proc.GetCTEMemoryBudget().Snapshot()
					cached = append(cached, used > 0)
					require.Equal(t, used > 0, f.op.ctr.keys != nil)
					require.Equal(t, used > 0, f.op.ctr.keyExec != nil)
				}
				got, err := f.run(t, proc)
				require.NoError(t, err)
				require.Equal(t, tc.want, got)
				require.Equal(t, tc.opened, f.opened)
				require.Equal(t, tc.cached, cached)
				f.reset(proc, nil)
				proc.SetMessageBoard(proc.GetMessageBoard().Reset())
			}
			_ = vm.HandleAllOp(f.op, func(_, op vm.Operator) error {
				op.Free(proc, false, nil)
				return nil
			})
			proc.Free()
			require.Zero(t, mp.CurrNB())
		})
	}
}

func TestLookupJoinInputEndsAtTheSwitch(t *testing.T) {
	proc := testutil.NewProcessWithOwnedMPool(t, "", mpool.MustNewZero())
	defer proc.Free()
	proc.SetMessageBoard(message.NewMessageBoard())
	f := newFixture(t, [][][]int64{{{1, 2, 3, 4, 5}}, {{6, 7, 8, 9, 10}}})
	f.source.unmarked = true
	require.NoError(t, vm.Prepare(f.op, proc))
	var got []int64
	for {
		result, err := vm.Exec(f.op, proc)
		require.NoError(t, err)
		if result.Batch == nil {
			break
		}
		if !result.Batch.Last() {
			got = append(got, vector.MustFixedColNoTypeCheck[int64](result.Batch.Vecs[1])...)
		}
	}
	require.Equal(t, []int64{10, 20, 30, 40, 50, 60, 70, 80, 90, 100}, got)
	require.Equal(t, [][]int64{{1, 2, 3, 4, 5}, nil}, f.opened)
	f.reset(proc, nil)
}

func TestLookupJoinKeepsStatisticsOfAllRounds(t *testing.T) {
	proc := testutil.NewProcessWithOwnedMPool(t, "", mpool.MustNewZero())
	defer proc.Free()
	proc.SetMessageBoard(message.NewMessageBoard())
	f := newFixture(t, [][][]int64{{{1, 2}}, {{3}}, {}})
	_, err := f.run(t, proc)
	require.NoError(t, err)
	require.EqualValues(t, 3, f.op.scan.OpAnalyzer.GetOpStats().InputRows)
	require.EqualValues(t, 3, f.op.build.OpAnalyzer.GetOpStats().InputRows)
	f.reset(proc, nil)
}

func TestLookupJoinReturnsOpenError(t *testing.T) {
	proc := testutil.NewProcessWithOwnedMPool(t, "", mpool.MustNewZero())
	defer proc.Free()
	proc.SetMessageBoard(message.NewMessageBoard())
	f := newFixture(t, [][][]int64{{{1}}, {}})
	f.openErr = moerr.NewInternalErrorNoCtx("open failed")
	_, err := f.run(t, proc)
	require.ErrorContains(t, err, "open failed")
	f.reset(proc, err)
	f.openErr = nil
	proc.SetMessageBoard(message.NewMessageBoard())
	got, err := f.run(t, proc)
	require.NoError(t, err)
	require.Equal(t, [][]int64{{10}, nil}, got)
	f.reset(proc, nil)
}

// Model the separately started build using the fixture's full reader.
func (f *fixture) enableNonLeading(proc *process.Process) {
	f.op.NonLeading = true
	f.op.StartFullBuild = func() error {
		op := f.op
		if _, err := op.Open(proc, op.scan, nil); err != nil {
			return err
		}
		if err := prepareAgain(op.scan, proc); err != nil {
			return err
		}
		op.build.JoinMapTag = op.FullBuildTag()
		if op.ctr.rounds > 0 {
			if err := prepareAgain(op.build, proc); err != nil {
				return err
			}
		}
		_, err := vm.ChildrenCall(op.build, proc, op.OpAnalyzer)
		return err
	}
}

// Each filtered reader in the fixture covers five blocks. An over-budget
// range must be declined before reading, with the remaining input probed
// against the unfiltered table.
func TestNonLeadingRecursiveLookup(t *testing.T) {
	hub := slices.Repeat([]int64{3}, maxUnsortedRows+1)
	for _, tc := range []struct {
		name   string
		blocks int
		quota  int64
		rounds [][][]int64
		opened [][]int64
		want   [][]int64
	}{
		{name: "no space for an extra copy", blocks: 800, quota: 1, rounds: [][][]int64{{{1}, {3}}, {{4}}},
			opened: [][]int64{{1}, {3}, {4}}, want: [][]int64{{10, 30}, {40}}},
		{name: "null batch between matches", blocks: 800, quota: 8, rounds: [][][]int64{{{1}, {nullKey}, {3, 2}}, {{4}}},
			opened: [][]int64{{1}, {2, 3}, {4}}, want: [][]int64{{10, 30, 20}, {40}}},
		{name: "unselective first key", blocks: 32, rounds: [][][]int64{{{1, 1, nullKey}}, {{2}}},
			opened: [][]int64{{1}, nil}, want: [][]int64{{10, 10}, {20}}},
		{name: "budget exceeded in second round", blocks: 72, rounds: [][][]int64{{{1}}, {{3}, {2, 2}}, {{4}}},
			opened: [][]int64{{1}, {3}, nil}, want: [][]int64{{10}, {30, 20, 20}, {40}}},
		{name: "exhausted budget and no further input", blocks: 80, rounds: [][][]int64{{{1}}, {{2}}, {}},
			opened: [][]int64{{1}, {2}}, want: [][]int64{{10}, {20}, nil}},
		{name: "deep chain", blocks: 800, rounds: [][][]int64{{{1}}, {{2}}, {{3}}, {{4}}, {{5}}, {{6}}},
			opened: [][]int64{{1}, {2}, {3}, {4}, nil}, want: [][]int64{{10}, {20}, {30}, {40}, {50}, {60}}},
		{name: "hub across batches", blocks: 800, rounds: [][][]int64{{{1}, hub, {4}}, {{5}}},
			opened: [][]int64{{1}, nil}, want: [][]int64{append(append([]int64{10}, slices.Repeat([]int64{30}, len(hub))...), 40), {50}}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			mp := mpool.MustNewZero()
			proc := testutil.NewProcessWithOwnedMPool(t, "", mp)
			proc.SetMessageBoard(message.NewMessageBoard())
			f := newFixture(t, tc.rounds)
			f.enableNonLeading(proc)
			if tc.quota > 0 {
				proc.SetResolveVariableFunc(func(string, bool, bool) (any, error) { return tc.quota, nil })
			}
			f.op.TableRows, f.op.TableBlocks = 1<<20, tc.blocks

			for range 2 {
				got, err := f.run(t, proc)
				require.NoError(t, err)
				require.Equal(t, tc.want, got)
				require.Equal(t, tc.opened, f.opened)
				f.reset(proc, nil)
				proc.SetMessageBoard(proc.GetMessageBoard().Reset())
			}
			_ = vm.HandleAllOp(f.op, func(_, op vm.Operator) error {
				op.Free(proc, false, nil)
				return nil
			})
			proc.Free()
			require.Zero(t, mp.CurrNB())
		})
	}
}

func TestNonLeadingSplitFrontier(t *testing.T) {
	proc := testutil.NewProcessWithOwnedMPool(t, "", mpool.MustNewZero())
	defer proc.Free()
	proc.SetMessageBoard(message.NewMessageBoard())
	vertex := newFixture(t, [][][]int64{{{1}, {2}, {1}, {101}, {3}, {4}}, {{5}, {6}}})
	vertex.op.PrimaryKey = true
	vertex.op.TableRows, vertex.op.TableBlocks = 1<<20, 800
	edge := newFixture(t, nil)
	edge.enableNonLeading(proc)
	edge.op.TableRows, edge.op.TableBlocks = 1<<20, 800
	edge.op.input.SetChildren([]vm.Operator{vertex.op})
	edge.op.joinMapTag = 8
	edge.op.setJoinMapTag(8)
	got, err := edge.run(t, proc)
	require.NoError(t, err)
	require.Equal(t, [][]int64{{10, 20, 10, 30, 40}, {50, 60}}, got)
	require.Equal(t, [][]int64{{1, 2, 3, 4, 101}, {5, 6}}, edge.opened)
	edge.reset(proc, nil)
}

// A result can reach MergeCTE before the join asks for the next batch.
// Its quota must still be available while the first probe is outstanding.
func TestNonLeadingSharedCTEBudget(t *testing.T) {
	proc := testutil.NewProcessWithOwnedMPool(t, "", mpool.MustNewZero())
	defer proc.Free()
	proc.SetMessageBoard(message.NewMessageBoard())
	proc.SetResolveVariableFunc(func(string, bool, bool) (any, error) { return int64(24), nil })
	budget := proc.GetCTEMemoryBudget()
	seed, err := budget.Reserve(proc.Ctx, 16)
	require.NoError(t, err)
	defer seed.Release()
	f := newFixture(t, [][][]int64{{{1}}})
	f.enableNonLeading(proc)
	f.op.TableRows, f.op.TableBlocks = 1<<20, 800
	require.NoError(t, vm.Prepare(f.op, proc))
	defer f.reset(proc, nil)
	result, err := vm.Exec(f.op, proc)
	require.NoError(t, err)
	require.Equal(t, 1, result.Batch.RowCount())
	require.Equal(t, [][]int64{{1}}, f.opened)
	output, err := budget.Reserve(proc.Ctx, 8)
	require.NoError(t, err)
	output.Release()
}

func TestNonLeadingLookupReopenError(t *testing.T) {
	mp := mpool.MustNewZero()
	proc := testutil.NewProcessWithOwnedMPool(t, "", mp)
	defer proc.Free()
	proc.SetMessageBoard(message.NewMessageBoard())
	f := newFixture(t, [][][]int64{{{3, 4}}})
	f.enableNonLeading(proc)
	f.op.TableRows, f.op.TableBlocks = 1<<20, 32
	open := f.op.Open
	var declined bool
	f.op.Open = func(proc *process.Process, scan *table_scan.TableScan, key *plan.Expr) (int, error) {
		if key == nil {
			require.True(t, declined)
			require.Nil(t, scan.Reader)
			require.Empty(t, scan.RuntimeFilterExprs)
			return 0, context.Canceled
		}
		n, err := open(proc, scan, key)
		require.NoError(t, err)
		require.Nil(t, scan.Reader)
		require.Len(t, scan.RuntimeFilterExprs, 1)
		declined = true
		return n, nil
	}
	_, err := f.run(t, proc)
	require.ErrorIs(t, err, context.Canceled)
	f.reset(proc, err)
	_, used, _ := proc.GetCTEMemoryBudget().Snapshot()
	require.Zero(t, used)
	f.op.Open = open
	proc.SetMessageBoard(proc.GetMessageBoard().Reset())
	got, err := f.run(t, proc)
	require.NoError(t, err)
	require.Equal(t, [][]int64{{30, 40}}, got)
	f.reset(proc, nil)
}

func TestLookupJoinString(t *testing.T) {
	f := newFixture(t, nil)
	var buf bytes.Buffer
	f.op.String(&buf)
	f.op.input.String(&buf)
	require.Equal(t, "lookup_join: lookup join lookup_join: round input ", buf.String())
	require.Equal(t, vm.LookupJoin, f.op.OpType())
	require.Equal(t, vm.LookupJoin, f.op.input.OpType())
}

func (f *fixture) free(proc *process.Process) {
	_ = vm.HandleAllOp(f.op, func(_, op vm.Operator) error {
		op.Free(proc, false, nil)
		return nil
	})
}

// The first key has eight rows. Extrapolating to the three new keys
// predicts 32 rows in total. The plan predicts 8 + 3*rowsPerKey. A
// twofold drop in the per-key forecast allows the higher IN budget.
func TestLookupJoinFinalRound(t *testing.T) {
	for _, tc := range []struct {
		name       string
		last       int64
		rowsPerKey float64
		limit      int
		filtered   bool
	}{
		{"last round", 2, 1, 10, true},
		{"later reuse", 3, 1, 10, false},
		{"half the forecast", 2, 4, 10, true},
		{"similar estimate", 2, 5, 10, false},
		{"at ordinary budget", 2, 5, 23, false},
		{"within ordinary budget", 2, 5, 24, true},
		{"previous work at limit", 2, 4, 8, false},
		{"same estimate", 2, 8, 10, false},
		{"no estimate", 2, 0, 10, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			mp := mpool.MustNewZero()
			proc := testutil.NewProcessWithOwnedMPool(t, "", mp)
			defer func() {
				proc.Free()
				require.Zero(t, mp.CurrNB())
			}()
			proc.SetMessageBoard(message.NewMessageBoard())
			// An extra probe round checks that even a wrong hint cannot
			// cut off the input or reuse a filtered build for different keys.
			f := newFixture(t, [][][]int64{{{5}}, {{1, 2, 1, nullKey}, {3}}, {{4, 7}}, {}})
			defer f.free(proc)
			f.op.TableRows = tc.limit * hashedFraction
			f.op.LastRound, f.op.RowsPerKey = tc.last, tc.rowsPerKey
			open := f.op.Open
			f.op.Open = func(p *process.Process, scan *table_scan.TableScan, key *plan.Expr) (int, error) {
				if tc.filtered && len(f.opened) == 1 {
					require.NotNil(t, key)
					require.Nil(t, f.op.ctr.keys)
					require.Nil(t, f.op.ctr.keyExec)
				}
				return open(p, scan, key)
			}
			for range 2 {
				f.fanout = 8
				f.endOfRound = func() {
					f.fanout = 1
					if f.source.round == 2 {
						_, used, _ := proc.GetCTEMemoryBudget().Snapshot()
						require.Zero(t, used)
					}
				}
				got, err := f.run(t, proc)
				require.NoError(t, err)
				require.Equal(t, [][]int64{slices.Repeat([]int64{50}, 8), {10, 20, 10, 30}, {40, 70}, nil}, got)
				want := [][]int64{{5}, nil}
				if tc.filtered {
					want = [][]int64{{5}, {1, 2, 3}, nil}
				}
				require.Equal(t, want, f.opened)
				f.reset(proc, nil)
				proc.SetMessageBoard(proc.GetMessageBoard().Reset())
			}
		})
	}
}

func TestLookupJoinCancelFinalBuild(t *testing.T) {
	proc := testutil.NewProcessWithOwnedMPool(t, "", mpool.MustNewZero())
	defer proc.Free()
	proc.SetMessageBoard(message.NewMessageBoard())
	f := newFixture(t, [][][]int64{{{5}}, {{1, 2, 3}}, {}})
	defer f.free(proc)
	f.op.LastRound, f.op.RowsPerKey, f.fanout = 2, 1, 4
	open := f.op.Open
	parent := proc.Ctx
	ctx, cancel := context.WithCancel(parent)
	defer cancel()
	proc.Ctx = ctx
	f.op.Open = func(p *process.Process, scan *table_scan.TableScan, key *plan.Expr) (int, error) {
		blocks, err := open(p, scan, key)
		if len(f.opened) == 2 {
			cancel()
		}
		return blocks, err
	}
	_, err := f.run(t, proc)
	require.ErrorIs(t, err, context.Canceled)
	require.Equal(t, [][]int64{{5}, {1, 2, 3}}, f.opened)
	f.reset(proc, err)
	_, used, _ := proc.GetCTEMemoryBudget().Snapshot()
	require.Zero(t, used)
	proc.Ctx, f.op.Open = parent, open
	proc.SetMessageBoard(proc.GetMessageBoard().Reset())
	got, err := f.run(t, proc)
	defer f.reset(proc, err)
	require.NoError(t, err)
	require.Equal(t, [][]int64{{50, 50, 50, 50}, {10, 10, 10, 10, 20, 20, 20, 20, 30, 30, 30, 30}, nil}, got)
}

// A bad estimate can change only one build. Even if the last scan sees
// more blocks than expected, an empty round must not read the table again.
// Any unexpected data must get the full build even if it is cheap to look up.
func TestLookupJoinFinalRoundLimit(t *testing.T) {
	for _, tc := range []struct {
		name   string
		next   [][]int64
		blocks int
	}{
		{"empty after block cap", nil, 100},
		{"unexpected input", [][]int64{{4}}, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			proc := testutil.NewProcessWithOwnedMPool(t, "", mpool.MustNewZero())
			defer proc.Free()
			proc.SetMessageBoard(message.NewMessageBoard())
			f := newFixture(t, [][][]int64{{{5}}, {{1, 2, 3}}, tc.next})
			defer f.free(proc)
			f.op.LastRound, f.op.RowsPerKey, f.fanout = 2, 1, 3
			f.endOfRound = func() { f.fanout = 1 }
			open := f.op.Open
			f.op.Open = func(p *process.Process, scan *table_scan.TableScan, key *plan.Expr) (int, error) {
				blocks, err := open(p, scan, key)
				if len(f.opened) == 2 {
					blocks = tc.blocks
				}
				return blocks, err
			}
			got, err := f.run(t, proc)
			require.NoError(t, err)
			want := [][]int64{{50, 50, 50}, {10, 20, 30}, nil}
			builds := [][]int64{{5}, {1, 2, 3}}
			if tc.next != nil {
				want[2] = []int64{40}
				builds = append(builds, nil)
			}
			require.Equal(t, want, got)
			require.Equal(t, builds, f.opened)
		})
	}
}

type skewReader struct {
	engine.Reader
	batches [][]int64
}

func (r *skewReader) Read(ctx context.Context, attrs []string, filter *plan.Expr, mp *mpool.MPool, out *batch.Batch) (bool, error) {
	if len(r.batches) == 0 {
		return true, nil
	}
	b := &tableReader{keys: r.batches[0]}
	r.batches = r.batches[1:]
	return b.Read(ctx, attrs, filter, mp, out)
}

// Use the scan's real runtime filter. After a full block of hits the
// filter retires and the last nonmatching row reaches the build, but the
// ordinary join still rejects it. A selective block keeps filtering.
func TestLookupJoinSkewedFinalBuild(t *testing.T) {
	mp := mpool.MustNewZero()
	proc := testutil.NewProcessWithOwnedMPool(t, "", mp)
	defer func() {
		proc.Free()
		require.Zero(t, mp.CurrNB())
	}()
	proc.SetMessageBoard(message.NewMessageBoard())
	f := newFixture(t, [][][]int64{{{5}}, {{1, 2, 3}}, {}})
	defer f.free(proc)
	f.op.LastRound, f.op.RowsPerKey, f.fanout = 2, 1, 4
	open := f.op.Open
	for _, hits := range []int{colexec.DefaultBatchSize, 1} {
		f.op.Open = func(p *process.Process, scan *table_scan.TableScan, key *plan.Expr) (int, error) {
			blocks, err := open(p, scan, key)
			if err == nil && len(f.opened) == 2 {
				require.NotNil(t, key)
				keys := slices.Repeat([]int64{1}, hits)
				keys = append(keys, slices.Repeat([]int64{4}, colexec.DefaultBatchSize-hits)...)
				scan.RuntimeFilterExprs = []*plan.Expr{key}
				scan.Reader = &skewReader{scan.Reader, [][]int64{keys, {2}, {3, 4}}}
			}
			return blocks, err
		}
		got, err := f.run(t, proc)
		require.NoError(t, err)
		want := append(slices.Repeat([]int64{10}, hits), 20, 30)
		require.Equal(t, [][]int64{{50, 50, 50, 50}, want, nil}, got)
		built := 4 + hits + 2
		if hits == colexec.DefaultBatchSize {
			built++
		}
		require.EqualValues(t, built, f.op.build.OpAnalyzer.GetOpStats().InputRows)
		f.reset(proc, nil)
		proc.SetMessageBoard(proc.GetMessageBoard().Reset())
	}
}
