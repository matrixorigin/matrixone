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

// leftUniqueCase is a LEFT or left SINGLE join on distinct build keys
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
	require.Equal(t, leftUniqueBatchSizes(c.probeRows, limit), sizes)
}

// A LEFT join and a left SINGLE join on distinct build keys give one output
// row per probe row, in probe order, with NULLs for a row without a match,
// cut into result batches as the row path cuts them. The cases cover no,
// some and all rows matched, NULL keys, NULL build values, constant columns
// on both sides, long strings, builds over several batches, small result
// batches, a probe batch continued over several calls and a spilled build.
func TestHashJoinLeftUniqueOutput(t *testing.T) {
	cases := make([]leftUniqueCase, 0, 28)
	for _, join := range []plan.Node_JoinType{plan.Node_LEFT, plan.Node_SINGLE} {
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

// Constant build and probe columns: the build gather has no row sources
// (ColumnSources is nil without a join map, as for a constant or DICT build
// column) and takes the row path's appends. The output equals
// appendOutputRow's value by value, for rows with and without a match.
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
			left, right := makeSource(6), makeSource(5)
			resultCols := []colexec.ResultPos{{Rel: 0, Pos: 0}, {Rel: 0, Pos: 1}, {Rel: 1, Pos: 1}, {Rel: 1, Pos: 0}}
			run := func(batched bool) *batch.Batch {
				arg := &HashJoin{JoinType: plan.Node_LEFT, ResultCols: resultCols}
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
				// Rows 0 and 3 have no match, row 5 has a NULL key.
				ctr.vs = []uint64{0, 1, 3, 0, 5, 2}
				ctr.zvs = []int64{1, 1, 1, 1, 1, 0}
				if batched {
					require.True(t, leftUniqueJoin(arg))
					ctr.lastIdx, ctr.vsIdx = 0, 0
					require.NoError(t, ctr.appendLeftUniqueChunk(arg, mp, 4))
					ctr.lastIdx, ctr.vsIdx = 4, 4
					require.NoError(t, ctr.appendLeftUniqueChunk(arg, mp, 2))
					require.NoError(t, ctr.finishLeftUniqueBatch(arg, mp))
				} else {
					for i := range 6 {
						row := outputRow{left: left, leftRow: int64(i)}
						if ctr.zvs[i] != 0 && ctr.vs[i] != 0 {
							row.right, row.rightRow = right, int64(ctr.vs[i]-1)
						}
						require.NoError(t, ctr.appendOutputRow(arg, proc, row))
					}
				}
				ctr.resBat.SetRowCount(6)
				out := ctr.resBat
				ctr.resBat, ctr.leftBat, ctr.rightBats = nil, nil, nil
				return out
			}
			got, want := run(true), run(false)
			for i := range 6 {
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

// The first chunks of a join map append build values row by row until those
// appends reach the number of build batches; only then does the path build
// the column index and gather, so a short probe of a large build does not pay
// for the index.
func TestHashJoinLeftUniqueGathersAfterRowAppends(t *testing.T) {
	c := leftUniqueCase{join: plan.Node_LEFT, probeRows: []int{10, 300}, buildRows: []int{8192, 8192, 100}, matchRate: 0.5}
	rng := rand.New(rand.NewSource(3))
	tc := newTestCase(t, []types.Type{types.T_int64.ToType()},
		[]colexec.ResultPos{colexec.NewResultPos(0, 0), colexec.NewResultPos(1, 1), colexec.NewResultPos(1, 2)},
		[][]*plan.Expr{{newExpr(0, types.T_int64.ToType())}, {newExpr(0, types.T_int64.ToType())}})
	tc.arg.JoinType, tc.arg.NonEqCond = c.join, nil
	tc.arg.LeftTypes, tc.arg.RightTypes = leftUniqueProbeTypes, leftUniqueBuildTypes
	tc.arg.HashOnPK, tc.barg.HashOnPK = true, true
	probe, build, _ := leftUniqueBatches(t, rng, c, tc.proc)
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
	_, err := vm.Exec(tc.barg, tc.proc)
	require.NoError(t, err)

	r, err := vm.Exec(tc.arg, tc.proc)
	require.NoError(t, err)
	require.Len(t, tc.arg.ctr.rightBats, 3)
	require.Equal(t, 10, r.Batch.RowCount())
	require.False(t, tc.arg.ctr.leftUniqueGathers)
	require.Equal(t, 10, tc.arg.ctr.leftUniqueRowAppends)

	r, err = vm.Exec(tc.arg, tc.proc)
	require.NoError(t, err)
	require.Equal(t, 300, r.Batch.RowCount())
	require.True(t, tc.arg.ctr.leftUniqueGathers)
}
