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

package hashjoin

import (
	"fmt"
	"math/rand"
	"slices"
	"strings"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/common/bitmap"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/matrixorigin/matrixone/pkg/vm"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
	"github.com/stretchr/testify/require"
)

// leftUniqueCase is a LEFT, FULL or left SINGLE join on distinct build keys
// without another condition. Probe: key BIGINT, s VARCHAR, n INT, c BIGINT
// constant. Build: key BIGINT (distinct), s VARCHAR, n BIGINT, c BIGINT
// constant. The output has every column of both sides.
type leftUniqueCase struct {
	join       plan.Node_JoinType
	probeRows  []int // rows per probe batch
	buildRows  []int // rows per build batch
	matchRate  float64
	nullKeys   float64
	limit      int // output rows per result batch; 0 is the default
	spill      bool
	longString bool
}

func (c leftUniqueCase) String() string {
	return fmt.Sprintf("%s/probe%v/build%v/match%.2f/null%.2f/limit%d/spill%v/long%v",
		c.join, c.probeRows, c.buildRows, c.matchRate, c.nullKeys, c.limit, c.spill, c.longString)
}

var (
	leftUniqueProbeTypes = []types.Type{types.T_int64.ToType(), types.T_varchar.ToType(), types.T_int32.ToType(), types.T_int64.ToType()}
	leftUniqueBuildTypes = []types.Type{types.T_int64.ToType(), types.T_varchar.ToType(), types.T_int64.ToType(), types.T_int64.ToType()}
)

func leftUniqueString(rng *rand.Rand, long bool, tag string, i int) string {
	if long && rng.Intn(2) == 0 {
		return fmt.Sprintf("%s-%d-%s", tag, i, strings.Repeat("x", 30+rng.Intn(40)))
	}
	return fmt.Sprintf("%s%d", tag, i)
}

// leftUniqueBatches makes the probe and build batches and the expected
// output rows, in probe order: probe values, then the build row of the key or
// NULLs.
func leftUniqueBatches(t *testing.T, rng *rand.Rand, c leftUniqueCase, proc *process.Process) (probe, build []*batch.Batch, want []string) {
	mp := proc.Mp()
	nBuild := 0
	for _, n := range c.buildRows {
		nBuild += n
	}
	keys := rng.Perm(nBuild)
	type buildRow struct {
		s    string
		sNil bool
		n    int64
		nNil bool
	}
	byKey := make(map[int64]buildRow, nBuild)
	at := 0
	for b, n := range c.buildRows {
		k, s, v := make([]int64, n), make([]string, n), make([]int64, n)
		var sNulls, vNulls []uint64
		for i := range n {
			k[i] = int64(keys[at])
			row := buildRow{s: leftUniqueString(rng, c.longString, "b", at), n: int64(at) * 3}
			s[i], v[i] = row.s, row.n
			if rng.Intn(10) == 0 {
				row.sNil = true
				sNulls = append(sNulls, uint64(i))
			}
			if rng.Intn(10) == 0 {
				row.nNil = true
				vNulls = append(vNulls, uint64(i))
			}
			byKey[k[i]] = row
			at++
		}
		bat := batch.NewWithSize(4)
		bat.Vecs[0] = testutil.MakeInt64Vector(k, nil, mp)
		bat.Vecs[1] = testutil.MakeVarcharVector(s, sNulls, mp)
		bat.Vecs[2] = testutil.MakeInt64Vector(v, vNulls, mp)
		var err error
		bat.Vecs[3], err = vector.NewConstFixed(types.T_int64.ToType(), int64(-7-b), n, mp)
		require.NoError(t, err)
		bat.SetRowCount(n)
		build = append(build, bat)
	}
	matched := make([]bool, nBuild)
	for b, n := range c.probeRows {
		k, s, v := make([]int64, n), make([]string, n), make([]int32, n)
		var kNulls, sNulls []uint64
		for i := range n {
			if rng.Float64() < c.matchRate && nBuild > 0 {
				k[i] = int64(rng.Intn(nBuild))
			} else {
				k[i] = int64(nBuild + rng.Intn(1000))
			}
			keyNull := rng.Float64() < c.nullKeys
			if keyNull {
				kNulls = append(kNulls, uint64(i))
			}
			s[i] = leftUniqueString(rng, c.longString, "p", i)
			sNull := rng.Intn(20) == 0
			if sNull {
				sNulls = append(sNulls, uint64(i))
			}
			v[i] = int32(b*100000 + i)
			line := fmt.Sprintf("%s|%s|%d|%d|", leftUniqueKeyText(k[i], keyNull), leftUniqueText(s[i], sNull), v[i], 11+b)
			if row, ok := byKey[k[i]]; ok && !keyNull {
				matched[k[i]] = true
				line += fmt.Sprintf("%s|%s|%d", leftUniqueText(row.s, row.sNil), leftUniqueKeyText(row.n, row.nNil), -7-leftUniqueBuildBatch(c.buildRows, row.n/3))
			} else {
				line += "NULL|NULL|NULL"
			}
			want = append(want, line)
		}
		bat := batch.NewWithSize(4)
		bat.Vecs[0] = testutil.MakeInt64Vector(k, kNulls, mp)
		bat.Vecs[1] = testutil.MakeVarcharVector(s, sNulls, mp)
		bat.Vecs[2] = testutil.MakeInt32Vector(v, nil, mp)
		var err error
		bat.Vecs[3], err = vector.NewConstFixed(types.T_int64.ToType(), int64(11+b), n, mp)
		require.NoError(t, err)
		bat.SetRowCount(n)
		probe = append(probe, bat)
	}
	if c.join == plan.Node_OUTER {
		for at, key := range keys {
			if matched[key] {
				continue
			}
			row := byKey[int64(key)]
			want = append(want, fmt.Sprintf("NULL|NULL|NULL|NULL|%s|%s|%d",
				leftUniqueText(row.s, row.sNil), leftUniqueKeyText(row.n, row.nNil), -7-leftUniqueBuildBatch(c.buildRows, int64(at))))
		}
	}
	return probe, build, want
}

// leftUniqueBuildBatch returns the build batch that holds build row at.
func leftUniqueBuildBatch(buildRows []int, at int64) int64 {
	for b, n := range buildRows {
		if at < int64(n) {
			return int64(b)
		}
		at -= int64(n)
	}
	return -1
}

func leftUniqueText(s string, null bool) string {
	if null {
		return "NULL"
	}
	return s
}

func leftUniqueKeyText(v int64, null bool) string {
	if null {
		return "NULL"
	}
	return fmt.Sprint(v)
}

func leftUniqueRow(bat *batch.Batch, i int) string {
	var b strings.Builder
	for j, vec := range bat.Vecs {
		if j > 0 {
			b.WriteByte('|')
		}
		switch {
		case vec.IsNull(uint64(i)):
			b.WriteString("NULL")
		case vec.GetType().Oid == types.T_varchar:
			b.WriteString(vec.GetStringAt(i))
		case vec.GetType().Oid == types.T_int32:
			fmt.Fprint(&b, vector.GetFixedAtWithTypeCheck[int32](vec, i))
		default:
			fmt.Fprint(&b, vector.GetFixedAtWithTypeCheck[int64](vec, i))
		}
	}
	return b.String()
}

// leftUniqueBatchSizes is the row path's cut: each probe batch ends a result
// batch, and a result batch holds at most limit rows.
func leftUniqueBatchSizes(probeRows []int, limit int) []int {
	var sizes []int
	for _, n := range probeRows {
		for ; n > limit; n -= limit {
			sizes = append(sizes, limit)
		}
		if n > 0 {
			sizes = append(sizes, n)
		}
	}
	return sizes
}

func runLeftUniqueCase(t *testing.T, c leftUniqueCase) {
	rng := rand.New(rand.NewSource(int64(len(c.String()))))
	tc := newTestCase(t, []types.Type{types.T_int64.ToType()},
		[]colexec.ResultPos{
			colexec.NewResultPos(0, 0), colexec.NewResultPos(0, 1), colexec.NewResultPos(0, 2), colexec.NewResultPos(0, 3),
			colexec.NewResultPos(1, 1), colexec.NewResultPos(1, 2), colexec.NewResultPos(1, 3),
		},
		[][]*plan.Expr{{newExpr(0, types.T_int64.ToType())}, {newExpr(0, types.T_int64.ToType())}})
	tc.arg.JoinType, tc.arg.NonEqCond = c.join, nil
	tc.arg.LeftTypes, tc.arg.RightTypes = leftUniqueProbeTypes, leftUniqueBuildTypes
	tc.arg.HashOnPK, tc.barg.HashOnPK = true, true
	if c.spill {
		tc.proc.Base.Lim.Size = 8 << 20
		tc.proc.Base.Lim.SpillSize = 64 << 20
		tc.arg.IsShuffle, tc.arg.ShuffleIdx, tc.arg.SpillThreshold = true, 0, 50
		tc.barg.IsShuffle, tc.barg.ShuffleIdx, tc.barg.SpillThreshold = true, 0, 50
		tc.barg.RuntimeFilterSpec = &plan.RuntimeFilterSpec{Tag: tc.arg.JoinMapTag + 1300}
	}
	probe, build, want := leftUniqueBatches(t, rng, c, tc.proc)
	freeTestChildren(tc.arg)
	tc.arg.Children = nil
	tc.arg.AppendChild(colexec.NewMockOperator().WithBatchs(probe))
	freeTestChildren(tc.barg)
	tc.barg.Children = nil
	tc.barg.AppendChild(colexec.NewMockOperator().WithBatchs(build))
	defer func() {
		tc.arg.Reset(tc.proc, false, nil)
		tc.barg.Reset(tc.proc, false, nil)
		tc.arg.Free(tc.proc, false, nil)
		freeTestChildren(tc.arg)
		tc.barg.Free(tc.proc, false, nil)
		freeTestChildren(tc.barg)
		tc.proc.Free()
		tc.cancel()
		require.Zero(t, tc.proc.Mp().CurrNB())
	}()

	require.NoError(t, tc.arg.Prepare(tc.proc))
	require.NoError(t, tc.barg.Prepare(tc.proc))
	if c.limit > 0 {
		// The limit is set when the result batch is made; make it first.
		require.NoError(t, tc.arg.resetResultBat(tc.proc))
		tc.arg.ctr.outputRowLimit = c.limit
	}
	_, err := vm.Exec(tc.barg, tc.proc)
	require.NoError(t, err)
	var got []string
	var sizes []int
	for {
		r, err := vm.Exec(tc.arg, tc.proc)
		require.NoError(t, err)
		if r.Batch != nil && r.Batch.RowCount() > 0 {
			sizes = append(sizes, r.Batch.RowCount())
			for i := range r.Batch.RowCount() {
				got = append(got, leftUniqueRow(r.Batch, i))
			}
		}
		if r.Status == vm.ExecStop || r.Batch == nil {
			break
		}
	}
	if c.spill {
		// A spilled join emits its buckets one after another, on main too.
		slices.Sort(got)
		slices.Sort(want)
		require.Equal(t, want, got)
		return
	}
	require.Equal(t, want, got)
	limit := c.limit
	if limit == 0 {
		limit = colexec.DefaultBatchSize
	}
	expected := leftUniqueBatchSizes(c.probeRows, limit)
	if c.join == plan.Node_OUTER {
		unmatched := len(want)
		for _, n := range c.probeRows {
			unmatched -= n
		}
		expected = append(expected, leftUniqueBatchSizes([]int{unmatched}, limit)...)
	}
	require.Equal(t, expected, sizes)
}

// LEFT, FULL and left SINGLE joins on distinct build keys give one output
// row per probe row, in probe order, with NULLs for a row without a match,
// followed for FULL by unmatched build rows. The cases cover no,
// some and all rows matched, NULL keys, NULL build values, constant columns
// on both sides, long strings, builds over several batches, small result
// batches, a probe batch continued over several calls and a spilled build.
func TestHashJoinLeftUniqueOutput(t *testing.T) {
	cases := make([]leftUniqueCase, 0, 42)
	for _, join := range []plan.Node_JoinType{plan.Node_LEFT, plan.Node_SINGLE, plan.Node_OUTER} {
		for _, match := range []float64{0, 0.5, 1} {
			cases = append(cases,
				leftUniqueCase{join: join, probeRows: []int{300, 1}, buildRows: []int{200}, matchRate: match},
				leftUniqueCase{join: join, probeRows: []int{5000, 4000}, buildRows: []int{8192, 3000}, matchRate: match, nullKeys: 0.05, longString: true},
				leftUniqueCase{join: join, probeRows: []int{1000, 999}, buildRows: []int{8192, 8192, 100}, matchRate: match, limit: 7},
				leftUniqueCase{join: join, probeRows: []int{700}, buildRows: []int{8192, 500}, matchRate: match, limit: 256, longString: true},
			)
		}
		cases = append(cases,
			leftUniqueCase{join: join, probeRows: []int{8192, 8192}, buildRows: []int{8192}, matchRate: 0.5, nullKeys: 0.1},
			leftUniqueCase{join: join, probeRows: []int{3000}, buildRows: []int{4096}, matchRate: 0.7, spill: true, longString: true},
		)
	}
	for _, c := range cases {
		t.Run(c.String(), func(t *testing.T) { runLeftUniqueCase(t, c) })
	}
}

// Constant build and probe columns, in a chunk of 10 rows with and without
// matches (UnionRowsFrom with the NULL vector; a constant source goes row by
// row), a chunk of 8 rows without a match (the NULL vector repeated) and a
// chunk of 2 rows (the row path's appends). The output equals
// appendOutputRow's value by value.
func TestHashJoinLeftUniqueConstantColumns(t *testing.T) {
	for _, shape := range []string{"fixed", "bytes", "null"} {
		t.Run(shape, func(t *testing.T) {
			proc := testutil.NewProcessWithOwnedMPool(t, "", mpool.MustNewZero())
			mp := proc.Mp()
			typ := types.T_varchar.ToType()
			if shape == "fixed" {
				typ = types.T_int32.ToType()
			}
			makeSource := func(n int) *batch.Batch {
				bat := batch.NewWithSize(2)
				var v *vector.Vector
				switch shape {
				case "fixed":
					var err error
					v, err = vector.NewConstFixed(typ, int32(7), n, mp)
					require.NoError(t, err)
				case "bytes":
					v = vector.NewVec(typ, mp)
					require.NoError(t, vector.SetConstBytes(v, []byte("constant payload, out of line"), n, mp))
					v.SetClass(vector.CONSTANT)
				case "null":
					v = vector.NewConstNull(typ, n, mp)
				}
				keys := make([]int32, n)
				for i := range keys {
					keys[i] = int32(i)
				}
				bat.Vecs[0], bat.Vecs[1] = testutil.MakeInt32Vector(keys, nil, mp), v
				bat.SetRowCount(n)
				return bat
			}
			left, right := makeSource(20), makeSource(5)
			resultCols := []colexec.ResultPos{{Rel: 0, Pos: 0}, {Rel: 0, Pos: 1}, {Rel: 1, Pos: 1}, {Rel: 1, Pos: 0}}
			run := func(batched bool) *batch.Batch {
				arg := &HashJoin{JoinType: plan.Node_LEFT, ResultCols: resultCols,
					RightTypes: []types.Type{*right.Vecs[0].GetType(), *right.Vecs[1].GetType()}}
				ctr := &arg.ctr
				ctr.leftBat, ctr.rightBats = left, []*batch.Batch{right}
				ctr.resBat = batch.NewWithSize(len(resultCols))
				ctr.resBatMP = mp
				for i, rp := range resultCols {
					src := left
					if rp.Rel == 1 {
						src = right
					}
					ctr.resBat.Vecs[i] = vector.NewVec(*src.Vecs[rp.Pos].GetType(), mp)
				}
				// Rows 0 and 3 have no match, row 5 has a NULL key, rows 10 to
				// 17 have no match.
				ctr.vs = []uint64{0, 1, 3, 0, 5, 2, 4, 1, 2, 3, 0, 0, 0, 0, 0, 0, 0, 0, 5, 1}
				ctr.zvs = []int64{1, 1, 1, 1, 1, 0, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1}
				if batched {
					require.True(t, leftUniqueJoin(arg))
					for _, chunk := range [][2]int{{0, 10}, {10, 8}, {18, 2}} {
						ctr.lastIdx, ctr.vsIdx = chunk[0], chunk[0]
						require.NoError(t, ctr.appendLeftUniqueChunk(arg, mp, chunk[1]))
					}
					require.NoError(t, ctr.finishLeftUniqueBatch(arg, mp))
				} else {
					for i := range 20 {
						row := outputRow{left: left, leftRow: int64(i)}
						if ctr.zvs[i] != 0 && ctr.vs[i] != 0 {
							row.right, row.rightRow = right, int64(ctr.vs[i]-1)
						}
						require.NoError(t, ctr.appendOutputRow(arg, proc, row))
					}
				}
				ctr.resBat.SetRowCount(20)
				out := ctr.resBat
				ctr.resBat, ctr.leftBat, ctr.rightBats = nil, nil, nil
				for i, null := range ctr.leftUniqueNulls {
					if null != nil {
						null.Free(mp)
						ctr.leftUniqueNulls[i] = nil
					}
				}
				return out
			}
			got, want := run(true), run(false)
			for i := range 20 {
				require.Equal(t, leftUniqueRow(want, i), leftUniqueRow(got, i), "row %d", i)
			}
			got.Clean(mp)
			want.Clean(mp)
			left.Clean(mp)
			right.Clean(mp)
			proc.Free()
			require.Zero(t, mp.CurrNB())
		})
	}
}

// Only LEFT and left SINGLE joins whose result columns come from the two
// sides take the batch path.
func TestHashJoinLeftUniqueEligibility(t *testing.T) {
	cols := []colexec.ResultPos{{Rel: 0, Pos: 0}, {Rel: 1, Pos: 0}}
	for _, c := range []struct {
		join  plan.Node_JoinType
		right bool
		cols  []colexec.ResultPos
		want  bool
	}{
		{plan.Node_LEFT, false, cols, true},
		{plan.Node_OUTER, true, cols, true},
		{plan.Node_OUTER, false, cols, true},
		{plan.Node_SINGLE, false, cols, true},
		{plan.Node_LEFT, true, cols, false},
		{plan.Node_SINGLE, true, cols, false},
		{plan.Node_INNER, false, cols, false},
		{plan.Node_ASOF_LEFT, false, cols, false},
		{plan.Node_MARK, false, cols, false},
		{plan.Node_SINGLE, false, []colexec.ResultPos{{Rel: 0, Pos: 0}, {Rel: -1, Pos: 0}}, false},
	} {
		got := leftUniqueJoin(&HashJoin{JoinType: c.join, IsRightJoin: c.right, ResultCols: c.cols})
		require.Equal(t, c.want, got, "%s right=%v", c.join, c.right)
	}
}

// A chunk without any match appends NULLs with empty string descriptors, also
// into a result batch reused after a chunk that copied an out-of-line string,
// and a chunk whose rows all match makes no NULL vector.
func TestHashJoinLeftUniqueNullRowsAndReuse(t *testing.T) {
	proc := testutil.NewProcessWithOwnedMPool(t, "", mpool.MustNewZero())
	mp := proc.Mp()
	str := types.T_varchar.ToType()
	keys := make([]int32, 20)
	for i := range keys {
		keys[i] = int32(i)
	}
	left := batch.NewWithSize(1)
	left.Vecs[0] = testutil.MakeInt32Vector(keys, nil, mp)
	left.SetRowCount(20)
	right := batch.NewWithSize(1)
	right.Vecs[0] = testutil.MakeVarcharVector([]string{strings.Repeat("x", 24), strings.Repeat("y", 30)}, nil, mp)
	right.SetRowCount(2)
	arg := &HashJoin{JoinType: plan.Node_LEFT, RightTypes: []types.Type{str},
		ResultCols: []colexec.ResultPos{{Rel: 0, Pos: 0}, {Rel: 1, Pos: 0}}}
	ctr := &arg.ctr
	ctr.leftBat, ctr.rightBats = left, []*batch.Batch{right}
	ctr.resBat = batch.NewWithSize(2)
	ctr.resBatMP = mp
	ctr.resBat.Vecs[0], ctr.resBat.Vecs[1] = vector.NewVec(types.T_int32.ToType(), mp), vector.NewVec(str, mp)
	defer func() {
		ctr.cleanBatch(proc)
		left.Clean(mp)
		right.Clean(mp)
		proc.Free()
		require.Zero(t, mp.CurrNB())
	}()
	chunk := func(first int, vs []uint64) {
		t.Helper()
		ctr.vs, ctr.zvs = vs, make([]int64, len(vs))
		for i := range ctr.zvs {
			ctr.zvs[i] = 1
		}
		ctr.lastIdx, ctr.vsIdx = first, 0
		require.NoError(t, ctr.appendLeftUniqueChunk(arg, mp, len(vs)))
		require.NoError(t, ctr.finishLeftUniqueBatch(arg, mp))
	}
	reuse := func() {
		ctr.resBat.CleanOnlyData()
		for _, v := range ctr.resBat.Vecs {
			v.SetClass(vector.FLAT)
			v.SetLength(0)
		}
	}

	// Every row matches: values copied, no NULL vector made.
	chunk(0, []uint64{1, 2, 1, 2, 1, 2, 1, 2, 1, 2})
	require.Equal(t, 10, ctr.resBat.Vecs[1].Length())
	require.False(t, ctr.resBat.Vecs[1].GetNulls().Any())
	for _, null := range ctr.leftUniqueNulls {
		require.Nil(t, null)
	}

	// One out-of-line match, then a reused batch whose chunk has no match.
	reuse()
	chunk(0, []uint64{1, 0, 0, 0, 0, 0, 0, 0, 0, 0})
	require.Equal(t, strings.Repeat("x", 24), ctr.resBat.Vecs[1].GetStringAt(0))
	reuse()
	chunk(10, []uint64{0, 0, 0, 0, 0, 0, 0, 0, 0, 0})
	col := vector.MustFixedColNoTypeCheck[types.Varlena](ctr.resBat.Vecs[1])
	require.Len(t, col, 10)
	for i := range col {
		require.True(t, ctr.resBat.Vecs[1].IsNull(uint64(i)))
		require.Equal(t, types.Varlena{}, col[i], "row %d keeps a stale descriptor", i)
	}
}

// String probe columns: NULL rows get empty descriptors also in a reused
// result batch (a whole-vector copy, a range copy and a constant NULL), and a
// constant out-of-line string gets its own payload in every row, as the row
// path appends it.
func TestHashJoinLeftUniqueProbeStrings(t *testing.T) {
	proc := testutil.NewProcessWithOwnedMPool(t, "", mpool.MustNewZero())
	mp := proc.Mp()
	str := types.T_varchar.ToType()
	long := strings.Repeat("x", 24)
	arg := &HashJoin{JoinType: plan.Node_LEFT, ResultCols: []colexec.ResultPos{{Rel: 0, Pos: 0}}}
	ctr := &arg.ctr
	ctr.resBat = batch.NewWithSize(1)
	ctr.resBatMP = mp
	ctr.resBat.Vecs[0] = vector.NewVec(str, mp)
	var probes []*batch.Batch
	defer func() {
		ctr.cleanBatch(proc)
		for _, b := range probes {
			b.Clean(mp)
		}
		proc.Free()
		require.Zero(t, mp.CurrNB())
	}()
	probe := func(vec *vector.Vector) *batch.Batch {
		b := batch.NewWithSize(1)
		b.Vecs[0] = vec
		b.SetRowCount(vec.Length())
		probes = append(probes, b)
		return b
	}
	flat := func(n, at int, value string, null bool) *batch.Batch {
		values := make([]string, n)
		for i := range values {
			values[i] = "a"
		}
		values[at] = value
		var nulls []uint64
		if null {
			nulls = []uint64{uint64(at)}
		}
		return probe(testutil.MakeVarcharVector(values, nulls, mp))
	}
	chunk := func(left *batch.Batch, first, count int) {
		t.Helper()
		ctr.resBat.CleanOnlyData()
		ctr.resBat.Vecs[0].SetClass(vector.FLAT)
		ctr.resBat.Vecs[0].SetLength(0)
		ctr.leftBat = left
		ctr.vs, ctr.zvs = make([]uint64, count), make([]int64, count)
		ctr.lastIdx, ctr.vsIdx = first, 0
		require.NoError(t, ctr.appendLeftUniqueChunk(arg, mp, count))
		require.NoError(t, ctr.finishLeftUniqueBatch(arg, mp))
		require.Equal(t, count, ctr.resBat.Vecs[0].Length())
	}
	requireEmptyNulls := func(name string) {
		t.Helper()
		v := ctr.resBat.Vecs[0]
		col := vector.MustFixedColNoTypeCheck[types.Varlena](v)
		for i := range col {
			if v.IsNull(uint64(i)) {
				require.Equal(t, types.Varlena{}, col[i], "%s: row %d keeps a stale descriptor", name, i)
			}
		}
	}

	// A whole probe vector in one chunk.
	chunk(flat(10, 0, long, false), 0, 10)
	chunk(flat(10, 0, "", true), 0, 10)
	require.True(t, ctr.resBat.Vecs[0].IsNull(0))
	requireEmptyNulls("whole vector")

	// A range of a longer probe vector.
	chunk(flat(20, 10, long, false), 10, 10)
	chunk(flat(20, 10, "", true), 10, 10)
	require.True(t, ctr.resBat.Vecs[0].IsNull(0))
	requireEmptyNulls("range")

	// A constant NULL probe column.
	chunk(flat(10, 0, long, false), 0, 10)
	chunk(probe(vector.NewConstNull(str, 10, mp)), 0, 10)
	require.True(t, ctr.resBat.Vecs[0].GetNulls().Count() == 10)
	requireEmptyNulls("constant NULL")

	// A constant out-of-line string: one payload per row.
	c := vector.NewVec(str, mp)
	require.NoError(t, vector.SetConstBytes(c, []byte(long), 10, mp))
	c.SetClass(vector.CONSTANT)
	chunk(probe(c), 0, 10)
	col := vector.MustFixedColNoTypeCheck[types.Varlena](ctr.resBat.Vecs[0])
	seen := make(map[uint32]bool)
	for i := range col {
		require.Equal(t, long, ctr.resBat.Vecs[0].GetStringAt(i))
		off, _ := col[i].OffsetLen()
		require.False(t, seen[off], "row %d shares a payload", i)
		seen[off] = true
	}
}

// Even a count-only FULL join must not emit matched build rows again.
func TestFullUniqueMarksOnlyConsumedRows(t *testing.T) {
	arg := &HashJoin{JoinType: plan.Node_OUTER, IsRightJoin: true}
	require.True(t, leftUniqueJoin(arg))
	require.False(t, arg.NeedBuildBatches())
	ctr := &arg.ctr
	ctr.probeTrackBuildMatches = arg.EmitUnmatchedBuild()
	ctr.rightRowsMatched = new(bitmap.Bitmap)
	require.NoError(t, ctr.rightRowsMatched.InitWithSize(4, bitmapTestMP))
	defer ctr.rightRowsMatched.Free()
	// Skip the prior and next slices, a miss, and a NULL with a stale ID.
	ctr.vs = []uint64{1, 2, 0, 3, 2, 4}
	ctr.zvs = []int64{1, 1, 1, 0, 1, 1}
	ctr.vsIdx = 1
	require.NoError(t, ctr.appendLeftUniqueChunk(arg, bitmapTestMP, 4))
	require.Equal(t, 1, int(ctr.rightRowsMatched.Count()))
	require.True(t, ctr.rightRowsMatched.Contains(1))
}
