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
	"math"
	mathbig "math/big"
	"math/rand/v2"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	pbplan "github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/plan"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/matrixorigin/matrixone/pkg/vm/engine"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
	"github.com/stretchr/testify/require"
)

type keyRunTestReader struct {
	engine.Reader
	runs bool
}

func (r *keyRunTestReader) LastReadHasKeyRuns() bool { return r.runs }
func (r *keyRunTestReader) Close() error             { return nil }

func bigDecimal(v *mathbig.Int) types.Decimal128 {
	unsigned := new(mathbig.Int).Set(v)
	if v.Sign() < 0 {
		unsigned.Add(unsigned, new(mathbig.Int).Lsh(mathbig.NewInt(1), 128))
	}
	low := new(mathbig.Int).And(unsigned, new(mathbig.Int).SetUint64(math.MaxUint64))
	return types.Decimal128{B0_63: low.Uint64(), B64_127: unsigned.Rsh(unsigned, 64).Uint64()}
}

// newHavingScan groups (k bigint, v bigint) by k with HAVING max(v) > limit.
func newHavingScan(t *testing.T, proc *process.Process, limit int64) *TableScan {
	typ := types.T_int64.ToType()
	cond, ok := NewRunCondition(RunMax, 1, 0, RunGreater, bigDecimal(mathbig.NewInt(limit)), 0)
	require.True(t, ok)
	scan := NewArgument()
	scan.Types = []pbplan.Type{plan.MakePlan2Type(&typ), plan.MakePlan2Type(&typ)}
	scan.Reader = &keyRunTestReader{runs: true}
	scan.GroupHaving = &GroupHaving{Cond: cond}
	t.Cleanup(func() {
		scan.ctr.having.freeKeys()
		if scan.ctr.buf != nil {
			scan.ctr.buf.Clean(proc.Mp())
			scan.ctr.buf = nil
		}
		scan.Release()
	})
	return scan
}

func (tableScan *TableScan) setHavingInput(t *testing.T, proc *process.Process, keys, values []int64, nullKey int) {
	if tableScan.ctr.buf != nil {
		tableScan.ctr.buf.Clean(proc.Mp())
	}
	bat := batch.NewWithSize(2)
	bat.Vecs[0] = vector.NewVec(types.T_int64.ToType(), tableScan.mp(proc))
	bat.Vecs[1] = vector.NewVec(types.T_int64.ToType(), tableScan.mp(proc))
	for i, k := range keys {
		require.NoError(t, vector.AppendFixed(bat.Vecs[0], k, i == nullKey, tableScan.mp(proc)))
		require.NoError(t, vector.AppendFixed(bat.Vecs[1], values[i], false, tableScan.mp(proc)))
	}
	bat.SetRowCount(len(keys))
	tableScan.ctr.buf = bat
}

func (tableScan *TableScan) havingRows() [][2]int64 {
	rows := make([][2]int64, 0, tableScan.ctr.buf.RowCount())
	keys := vector.MustFixedColNoTypeCheck[int64](tableScan.ctr.buf.Vecs[0])
	values := vector.MustFixedColNoTypeCheck[int64](tableScan.ctr.buf.Vecs[1])
	for i := range tableScan.ctr.buf.RowCount() {
		rows = append(rows, [2]int64{keys[i], values[i]})
	}
	return rows
}

func TestGroupHavingKeepsExactlyTheOpenAndPassingGroups(t *testing.T) {
	proc := testutil.NewProcess(t)
	t.Cleanup(proc.Free)
	rnd := rand.New(rand.NewPCG(3, 4))
	const limit = 97
	scan := newHavingScan(t, proc, limit)
	dropped := 0
	for round := range 400 {
		scan.GroupHaving.SendKeys = round%2 == 1
		n := 1 + rnd.IntN(300)
		keys, values := make([]int64, n), make([]int64, n)
		best := map[int64]int64{}
		k := int64(-50)
		for i := range keys {
			if rnd.IntN(3) == 0 {
				k += 1 + rnd.Int64N(3)
			}
			keys[i], values[i] = k, rnd.Int64N(100)
			best[k] = max(best[k], values[i])
		}
		var want [][2]int64
		all := make([][2]int64, 0, n)
		for i, k := range keys {
			all = append(all, [2]int64{k, values[i]})
			if k == keys[0] || k == keys[n-1] || best[k] > limit {
				want = append(want, [2]int64{k, values[i]})
			}
		}
		// A batch that would lose too few rows stays as it is.
		if tooFewDropped(n-len(want), n) {
			want = all
		}
		// Look at every batch, whatever the last one dropped.
		scan.ctr.having.skip, scan.ctr.having.active = 0, true
		scan.setHavingInput(t, proc, keys, values, -1)
		require.NoError(t, scan.applyGroupHaving(proc))
		require.Equal(t, want, scan.havingRows())
		dropped += n - len(want)
		kept := map[int64]bool{}
		for _, row := range want {
			kept[row[0]] = true
		}
		var skipped []int64
		for i, k := range keys {
			if !kept[k] && (i == 0 || keys[i-1] != k) {
				skipped = append(skipped, k)
			}
		}
		// The parent gets the keys or the number, once.
		if sent := scan.TakeSkippedGroupKeys(); scan.GroupHaving.SendKeys && len(skipped) > 0 {
			require.Equal(t, skipped, vector.MustFixedColNoTypeCheck[int64](sent))
			sent.Free(sent.MPool())
			skipped = nil
		} else {
			require.Nil(t, sent)
		}
		require.Equal(t, int64(len(skipped)), scan.TakeSkippedGroups())
		require.Nil(t, scan.TakeSkippedGroupKeys())
		require.Zero(t, scan.TakeSkippedGroups())
	}
	require.Positive(t, dropped)
	require.Equal(t, int64(dropped), scan.ctr.having.dropped)
}

func TestGroupHavingLeavesUnprovenBatches(t *testing.T) {
	proc := testutil.NewProcess(t)
	t.Cleanup(proc.Free)
	keys, values := []int64{1, 2, 3, 4, 5, 6, 7, 8}, make([]int64, 8)
	for name, tc := range map[string]struct {
		keys    []int64
		nullKey int
		reader  engine.Reader
		want    int
	}{
		"complete groups fail": {keys, -1, &keyRunTestReader{runs: true}, 2},
		"no claim":             {keys, -1, &keyRunTestReader{}, 8},
		"other reader":         {keys, -1, &localDomainTestReader{}, 8},
		"unordered keys":       {[]int64{1, 3, 2, 4, 5, 6, 7, 8}, -1, &keyRunTestReader{runs: true}, 8},
		"null key":             {keys, 1, &keyRunTestReader{runs: true}, 8},
		"two groups":           {[]int64{1, 1, 1, 1, 2, 2, 2, 2}, -1, &keyRunTestReader{runs: true}, 8},
		"too few rows":         {[]int64{1, 2, 3, 4, 5, 6, 7, 7}, -1, &keyRunTestReader{runs: true}, 8},
	} {
		t.Run(name, func(t *testing.T) {
			scan := newHavingScan(t, proc, 90)
			scan.Reader = tc.reader
			scan.setHavingInput(t, proc, tc.keys, values, tc.nullKey)
			require.NoError(t, scan.applyGroupHaving(proc))
			require.Equal(t, tc.want, scan.ctr.buf.RowCount())
		})
	}
}

// Batches that lose too little make the step pause for longer and longer, at
// the cost of a short trial; one that loses enough ends the pauses.
func TestGroupHavingPausesWithoutGain(t *testing.T) {
	proc := testutil.NewProcess(t)
	t.Cleanup(proc.Free)
	scan := newHavingScan(t, proc, 90)
	const rows, batches = 4096, 1000
	keys, values := make([]int64, rows), make([]int64, rows)
	// drop of ten groups fail HAVING.
	apply := func(drop int) (dropped int) {
		for i := range keys {
			keys[i], values[i] = int64(i/2), 99
			if i/2%10 < drop {
				values[i] = 0
			}
		}
		scan.setHavingInput(t, proc, keys, values, -1)
		require.NoError(t, scan.applyGroupHaving(proc))
		return rows - scan.ctr.buf.RowCount()
	}
	for _, drop := range []int{0, 1, 7} {
		scan.resetGroupHaving()
		for range batches {
			require.Zero(t, apply(drop))
		}
		require.Positive(t, scan.ctr.having.tested)
		require.LessOrEqual(t, scan.ctr.having.tested, int64(10*groupHavingTrialRows))
		require.Equal(t, groupHavingMaxPause, scan.ctr.having.pause)
	}
	for range groupHavingMaxPause {
		apply(9)
	}
	require.Positive(t, apply(9))
	require.True(t, scan.ctr.having.active)
	require.Zero(t, scan.ctr.having.pause)
	// A batch that would lose too little stays whole, then the step rests.
	require.Zero(t, apply(1))
	require.Zero(t, apply(9))

	// The next execution starts afresh.
	scan.resetGroupHaving()
	require.Positive(t, apply(9))
}

// Groups longer than the trial are decided on the whole batch.
func TestGroupHavingTrialWithLongGroups(t *testing.T) {
	proc := testutil.NewProcess(t)
	t.Cleanup(proc.Free)
	scan := newHavingScan(t, proc, 90)
	keys, values := make([]int64, 8192), make([]int64, 8192)
	for i := range keys {
		keys[i] = int64(i / 700)
	}
	scan.setHavingInput(t, proc, keys, values, -1)
	require.NoError(t, scan.applyGroupHaving(proc))
	require.Equal(t, 700+8192%700, scan.ctr.buf.RowCount())
}

// The step charges its bitmap to the statement like the scan's output. Without
// memory for it the step stays off and the batch is whole.
func TestGroupHavingMemory(t *testing.T) {
	proc := testutil.NewProcess(t)
	t.Cleanup(proc.Free)
	registry, err := mpool.NewAllocationAccountRegistry(1, 128)
	require.NoError(t, err)
	account, err := registry.Open(1 << 20)
	require.NoError(t, err)
	t.Cleanup(func() {
		require.Zero(t, account.Snapshot().Used)
		_, _, err := registry.CompleteTerminal(account)
		require.NoError(t, err)
	})
	mp, err := proc.Mp().WithAccount(account, mpool.AllocationOwnerSelection, 1, mpool.AllocationCapacityClassDefault)
	require.NoError(t, err)

	const rows = 8192
	keys, values := make([]int64, rows), make([]int64, rows)
	for i := range keys {
		keys[i] = int64(i)
	}
	scan := newHavingScan(t, proc, 90)
	scan.OutputAllocation = mp
	scan.setHavingInput(t, proc, keys, values, -1)
	before := account.Snapshot().Used
	rest, err := mp.Alloc(int(1<<20-before), true)
	require.NoError(t, err)
	require.NoError(t, scan.applyGroupHaving(proc))
	require.Equal(t, rows, scan.ctr.buf.RowCount())
	require.True(t, scan.ctr.having.off)

	mp.Free(rest)

	// Batches that lose rows, stay whole or are not looked at leave nothing
	// allocated that the next read might need. The keys go with their reader.
	for _, sendKeys := range []bool{false, true} {
		scan.resetGroupHaving()
		scan.GroupHaving.SendKeys = sendKeys
		for _, input := range []struct {
			runs  bool
			value int64
			left  int
		}{{true, 0, 2}, {true, 0, 2}, {false, 0, rows}, {true, 0, 2}, {true, 99, rows}, {true, 0, rows}} {
			for i := range values {
				values[i] = input.value
			}
			scan.Reader = &keyRunTestReader{runs: input.runs}
			scan.ctr.buf.Clean(mp)
			scan.ctr.buf = nil
			scan.setHavingInput(t, proc, keys, values, -1)
			before := account.Snapshot().Used
			require.NoError(t, scan.applyGroupHaving(proc))
			require.Equal(t, input.left, scan.ctr.buf.RowCount())
			sent := scan.TakeSkippedGroupKeys()
			require.Equal(t, sendKeys && input.left == 2, sent != nil)
			if sent != nil {
				require.Equal(t, rows-2, sent.Length())
				require.Greater(t, account.Snapshot().Used, before)
				sent.Free(sent.MPool())
			}
			require.Equal(t, before, account.Snapshot().Used)
		}
	}

	// Memory for some of the keys only: the batch passes whole.
	scan.resetGroupHaving()
	before = account.Snapshot().Used
	rest, err = mp.Alloc(int(1<<20-before-24<<10), true)
	require.NoError(t, err)
	held := account.Snapshot().Used
	require.NoError(t, scan.applyGroupHaving(proc))
	require.Equal(t, rows, scan.ctr.buf.RowCount())
	require.True(t, scan.ctr.having.off)
	require.Nil(t, scan.TakeSkippedGroupKeys())
	require.Equal(t, held, account.Snapshot().Used)
	mp.Free(rest)

	// Keys that nobody takes go with the next batch or the execution.
	scan.resetGroupHaving()
	require.NoError(t, scan.applyGroupHaving(proc))
	require.Equal(t, 2, scan.ctr.buf.RowCount())
	require.Greater(t, account.Snapshot().Used, before)
	scan.resetGroupHaving()
	require.Equal(t, before, account.Snapshot().Used)
	scan.ctr.buf.Clean(mp)
	scan.ctr.buf = nil
}

// The condition must agree with exact arithmetic for all types, also at the
// ends of their ranges.
func TestRunConditionAgainstBigIntegers(t *testing.T) {
	proc := testutil.NewProcess(t)
	t.Cleanup(proc.Free)
	mp := proc.Mp()
	rnd := rand.New(rand.NewPCG(5, 6))
	const rows = 600
	keep := map[RunCompareOp]func(c int) bool{
		RunEqual: func(c int) bool { return c == 0 }, RunLess: func(c int) bool { return c < 0 },
		RunLessEqual: func(c int) bool { return c <= 0 }, RunGreater: func(c int) bool { return c > 0 },
		RunGreaterEqual: func(c int) bool { return c >= 0 },
	}
	for _, typ := range []types.Type{
		types.T_int8.ToType(), types.T_int16.ToType(), types.T_int32.ToType(), types.T_int64.ToType(),
		types.T_uint8.ToType(), types.T_uint16.ToType(), types.T_uint32.ToType(), types.T_uint64.ToType(),
		types.New(types.T_decimal64, 15, 2), types.New(types.T_decimal64, 18, 18),
	} {
		arg := vector.NewVec(typ, mp)
		require.NoError(t, arg.PreExtend(rows, mp))
		arg.SetLength(rows)
		size := typ.TypeSize()
		data := vector.MustFixedColAsSlice[byte](arg, rows*size)
		values := make([]*mathbig.Int, rows)
		for i := range values {
			raw := data[i*size : (i+1)*size]
			fill := byte(rnd.IntN(3) - 1) // small values, or 0xff and 0 for the ends
			for b := range raw {
				raw[b] = fill
			}
			raw[0] = byte(rnd.Uint32())
			if rnd.IntN(3) == 0 {
				raw[size-1] ^= 0x80
			}
			unsigned := new(mathbig.Int)
			for b := size - 1; b >= 0; b-- {
				unsigned.Lsh(unsigned, 8).Add(unsigned, mathbig.NewInt(int64(raw[b])))
			}
			if !typ.Oid.IsUnsignedInt() && raw[size-1]&0x80 != 0 {
				unsigned.Sub(unsigned, new(mathbig.Int).Lsh(mathbig.NewInt(1), uint(8*size)))
			}
			values[i] = unsigned
		}
		bounds := []int32{0}
		for i := int32(1); i < rows; i++ {
			if rnd.IntN(3) == 0 {
				bounds = append(bounds, i)
			}
		}
		bounds = append(bounds, rows)
		for _, op := range []RunAggregateOp{RunCount, RunSum, RunMin, RunMax} {
			scale := typ.Scale
			if op == RunCount {
				scale = 0
			}
			unit := new(mathbig.Int).Exp(mathbig.NewInt(10), mathbig.NewInt(int64(scale)), nil)
			want := make([]*mathbig.Int, len(bounds)-1)
			for run := range want {
				group := values[bounds[run]:bounds[run+1]]
				res := new(mathbig.Int).Set(group[0])
				for _, v := range group[1:] {
					switch {
					case op == RunSum:
						res.Add(res, v)
					case op == RunMin && v.Cmp(res) < 0, op == RunMax && v.Cmp(res) > 0:
						res.Set(v)
					}
				}
				if op == RunCount {
					res.SetInt64(int64(len(group)))
				}
				want[run] = res
			}
			edge := new(mathbig.Int).Lsh(mathbig.NewInt(1), 123)
			constants := make([]*mathbig.Int, 0, 19)
			constants = append(constants, mathbig.NewInt(0), mathbig.NewInt(1), mathbig.NewInt(-1), mathbig.NewInt(300), mathbig.NewInt(math.MaxInt64),
				mathbig.NewInt(math.MinInt64), new(mathbig.Int).Sub(edge, mathbig.NewInt(1)), new(mathbig.Int).Neg(edge), edge)
			for range 5 {
				constants = append(constants, want[rnd.IntN(len(want))], new(mathbig.Int).Quo(want[rnd.IntN(len(want))], unit))
			}
			for _, constant := range constants {
				for _, constantScale := range []int32{0, scale / 2, scale} {
					limit := new(mathbig.Int).Mul(constant, new(mathbig.Int).Exp(mathbig.NewInt(10), mathbig.NewInt(int64(scale-constantScale)), nil))
					for cmp, passes := range keep {
						cond, ok := NewRunCondition(op, 0, scale, cmp, bigDecimal(constant), constantScale)
						if !ok {
							require.Greater(t, limit.BitLen(), 123, "%s", limit)
							continue
						}
						pass := make([]bool, len(want))
						require.True(t, cond.check(arg, bounds, pass))
						for run := range want {
							require.Equal(t, passes(want[run].Cmp(limit)), pass[run], "%s op %d cmp %d: %s, %s", typ, op, cmp, want[run], limit)
						}
					}
				}
			}
		}
		arg.Free(mp)
	}
}

func TestRunConditionNeedsTheColumnsScale(t *testing.T) {
	_, ok := NewRunCondition(RunSum, 0, 2, RunGreater, types.Decimal128{B0_63: 3000}, 3)
	require.False(t, ok)
}

func TestRunAggregateIsExact(t *testing.T) {
	d64, d128 := types.New(types.T_decimal64, 15, 2), types.New(types.T_decimal128, 37, 2)
	for _, tc := range []struct {
		op          RunAggregateOp
		arg, result types.Type
		want        bool
	}{
		{RunCount, types.T_varchar.ToType(), types.T_int64.ToType(), true},
		{RunSum, d64, d128, true},
		{RunSum, d128, d128, false},
		{RunSum, types.T_int64.ToType(), types.New(types.T_decimal128, 38, 0), true},
		{RunSum, types.T_int64.ToType(), types.T_int64.ToType(), false},
		{RunSum, types.T_int32.ToType(), types.T_int64.ToType(), true},
		{RunSum, types.T_float64.ToType(), types.T_float64.ToType(), false},
		{RunMax, d64, d64, true},
		{RunMax, types.T_date.ToType(), types.T_date.ToType(), true},
		{RunMin, types.T_varchar.ToType(), types.T_varchar.ToType(), false},
	} {
		require.Equal(t, tc.want, RunAggregateIsExact(tc.op, tc.arg, tc.result), "%d(%s) %s", tc.op, tc.arg, tc.result)
	}
}
