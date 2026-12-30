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

package compile

import (
	"strings"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/aggexec"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/group"
	"github.com/matrixorigin/matrixone/pkg/vm"
	"github.com/matrixorigin/matrixone/pkg/vm/engine"
	"github.com/stretchr/testify/require"
)

// The shuffle input is (supplier, brand, type, size), but the DISTINCT
// outputs (brand, type, size, supplier). COUNT must follow that remapping.
func shuffledCountPlan(t *testing.T) (*Compile, *plan.Node, *plan.Node, *Scope) {
	t.Helper()
	c := newDistinctSetTestCompile(t)
	t.Cleanup(c.proc.Free)
	c.addr, c.isPrepare, c.ncpu = "127.0.0.1:18000", false, 2
	c.cnList = engine.Nodes{{Addr: c.addr, Mcpu: 2}}
	input := &plan.Node{Stats: &plan.Stats{Dop: 2}}
	child := &plan.Node{NodeType: plan.Node_AGG, Children: []int32{0},
		Stats: &plan.Stats{Dop: 2, Outcnt: 5_500_000, Cost: 11_000_000, HashmapStats: &plan.HashMapStats{Shuffle: true, ShuffleColIdx: 3}},
		GroupBy: []*plan.Expr{
			finalMergeTestKey(types.New(types.T_char, 10, 0), 1, 25),
			finalMergeTestKey(types.New(types.T_varchar, 25, 0), 2, 150),
			finalMergeTestKey(types.T_int32.ToType(), 3, 50),
			finalMergeTestKey(types.T_int32.ToType(), 0, 1e6),
		}}
	parent := &plan.Node{
		NodeType: plan.Node_AGG, Children: []int32{1},
		GroupingFlag: []bool{true, true, true},
		Stats:        &plan.Stats{HashmapStats: &plan.HashMapStats{}},
	}
	for i, key := range child.GroupBy {
		child.ProjectList = append(child.ProjectList, plan.NewColExpr(key.Typ, -1, int32(i), ""))
		col := plan.NewColExpr(key.Typ, 0, int32(i), "")
		col.Ndv = key.Ndv
		if i < 3 {
			parent.GroupBy = append(parent.GroupBy, col)
		} else {
			parent.AggList = []*plan.Expr{plan.NewFunctionExpr(types.T_int64.ToType().PlanType(), &plan.ObjectRef{Obj: aggexec.AggIdOfCountColumn, ObjName: "count"}, []*plan.Expr{col})}
		}
	}
	q := &plan.Query{Nodes: []*plan.Node{input, child, parent}}
	c.pn = &plan.Plan{Plan: &plan.Plan_Query{Query: q}}
	s := newDistinctSetTestScope(c)
	s.NodeInfo = c.cnList[0]
	ss := c.compileLocalShuffleGroup(child, []*Scope{s}, q.Nodes)
	c.compileProjection(child, ss)
	c.setAnalyzeCurrent(ss, 2)
	return c, parent, child, s
}

func TestShuffledCountFallback(t *testing.T) {
	for _, tc := range []struct {
		name string
		edit func(*Compile, *plan.Node, *plan.Node, *group.Group)
	}{
		{"small input", func(_ *Compile, _, d *plan.Node, _ *group.Group) { d.Stats.Outcnt = 100 }},
		{"few tuples per key", func(_ *Compile, n, _ *plan.Node, _ *group.Group) { n.GroupBy[0].Ndv = 1000 }},
		{"strong reduction", func(_ *Compile, _, d *plan.Node, _ *group.Group) { d.Stats.Cost = 1e8 }},
		{"count star", func(_ *Compile, n, _ *plan.Node, _ *group.Group) {
			n.AggList[0].GetF().Func.Obj = aggexec.AggIdOfCountStar
		}},
		{"nullable mismatch", func(_ *Compile, n, _ *plan.Node, _ *group.Group) { n.GroupBy[0].Typ.NotNullable = true }},
		{"different counted column", func(_ *Compile, n, _ *plan.Node, _ *group.Group) { n.AggList[0].GetF().Args[0].GetCol().ColPos = 2 }},
		{"different grouping order", func(_ *Compile, n, _ *plan.Node, _ *group.Group) { n.GroupBy[0].GetCol().ColPos = 1 }},
		{"projected constant", func(_ *Compile, _, d *plan.Node, _ *group.Group) { d.ProjectList[1] = &plan.Expr{} }},
		{"collation", func(_ *Compile, n, d *plan.Node, _ *group.Group) {
			n.GroupBy[0].Typ.Charset = uint32(types.CharsetUTF8MB4UnicodeCI)
			d.GroupBy[0].Typ.Charset = n.GroupBy[0].Typ.Charset
		}},
		{"partial", func(_ *Compile, _, _ *plan.Node, g *group.Group) { g.NeedEval = false }},
		{"rollup", func(_ *Compile, n, _ *plan.Node, _ *group.Group) { n.GroupingFlag[1] = false }},
		{"alternate hash key", func(_ *Compile, _, _ *plan.Node, g *group.Group) { g.GroupByHashKey = []int32{0, 1} }},
		{"explicit spill", func(_ *Compile, n, _ *plan.Node, _ *group.Group) { n.SpillMem = 1 << 20 }},
		{"two CNs", func(c *Compile, _, _ *plan.Node, _ *group.Group) {
			c.cnList = append(c.cnList, engine.Node{Addr: "127.0.0.1:18001"})
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c, n, child, s := shuffledCountPlan(t)
			defer s.release()
			defer s.FreeOperator(c)
			d := s.RootOp.(*group.Group)
			tc.edit(c, n, child, d)
			partial := constructGroup(c.proc.Ctx, n, child, false, 0, c.proc)
			defer partial.Release()
			require.False(t, c.fuseShuffledCount(n, child, s, partial))
			require.Len(t, d.GroupBy, 4)
			require.Empty(t, d.Aggs)
			require.Len(t, d.ProjectList, 4)
		})
	}
}

func TestShuffledCountMerge(t *testing.T) {
	// Both plans must merge the same counts, including zero for the
	// group whose only supplier is NULL.
	want := map[string]int64{"ax": 4, "ax ": 2, "z": 0}
	for _, tc := range []struct {
		name  string
		fused bool
		spill int64
	}{
		{name: "unfused"},
		{name: "resident", fused: true},
		{name: "spill", fused: true, spill: 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c, n, child, s := shuffledCountPlan(t)
			proc := c.proc
			local := s.RootOp.(*group.Group)
			if !tc.fused {
				// Keep the shuffle but make the DISTINCT too small to fuse.
				child.Stats.Outcnt = 100
			}
			root := c.compileMergeGroup(n, []*Scope{s}, c.pn.GetQuery().Nodes, false)[0]
			defer root.release()
			defer root.FreeOperator(c)
			output := s.RootOp.GetOperatorBase().GetChildren(0).(*group.Group)
			require.True(t, local.NeedEval)
			if tc.fused {
				require.Same(t, local, output)
				require.Len(t, local.GroupBy, 3)
				require.Nil(t, local.ProjectList)
				require.True(t, local.Aggs[0].IsDistinct())
				require.Same(t, child.GroupBy[3], local.Aggs[0].GetArgExpressions()[0])
			} else {
				require.Same(t, local, output.GetChildren(0))
				require.False(t, output.NeedEval)
				require.Empty(t, local.Aggs)
			}
			require.Len(t, child.GroupBy, 4)
			merge := root.RootOp.(*group.MergeGroup)
			require.False(t, merge.Aggs[0].IsDistinct())
			require.True(t, merge.PartialKeyNullable)
			require.EqualValues(t, group.HStr, merge.PartialHashMode)

			// MergeGroup consumes a fused final count as an ordinary COUNT
			// partial. Check the declared layout here and actual NULLs below.
			state, ok, err := group.PartialStateTypes(proc.Mp(), merge.Aggs)
			require.NoError(t, err)
			require.True(t, ok)
			require.Len(t, state, 1)
			require.Equal(t, types.T_int64, state[0].Oid)

			// Exercise the compiled operators on two streams with distinct
			// supplier domains, reversed dimension order and NULLs.
			type row struct {
				supp        int32
				brand, kind string
			}
			worker := func(lane int, rows []row) []*batch.Batch {
				b := batch.NewWithSize(4)
				defer b.Clean(proc.Mp())
				for _, key := range child.GroupBy {
					b.Vecs[key.GetCol().ColPos] = vector.NewVec(types.MustTypeFromPlan(key.Typ), proc.Mp())
				}
				for _, r := range rows {
					require.NoError(t, vector.AppendFixed(b.Vecs[0], r.supp, r.supp == 0, proc.Mp()))
					require.NoError(t, vector.AppendBytes(b.Vecs[1], []byte(r.brand), r.brand == "", proc.Mp()))
					require.NoError(t, vector.AppendBytes(b.Vecs[2], []byte(r.kind), false, proc.Mp()))
					require.NoError(t, vector.AppendFixed(b.Vecs[3], int32(3), false, proc.Mp()))
				}
				b.SetRowCount(len(rows))
				op := dupOperator(local, lane, 2).(*group.Group)
				defer op.Release()
				defer op.Free(proc, false, nil)
				op.SpillMem = tc.spill
				op.AppendChild(colexec.NewMockOperator().WithBatchs([]*batch.Batch{b, b}))
				require.NoError(t, op.Prepare(proc))
				if !tc.fused {
					partial := dupOperator(output, lane, 2).(*group.Group)
					defer partial.Release()
					defer partial.Free(proc, false, nil)
					partial.AppendChild(op)
					require.NoError(t, partial.Prepare(proc))
					op = partial
				}
				var out []*batch.Batch
				for {
					result, err := vm.Exec(op, proc)
					require.NoError(t, err)
					if result.Batch == nil {
						break
					}
					require.Len(t, result.Batch.Vecs, 4)
					require.Equal(t, state[0].Oid, result.Batch.Vecs[3].GetType().Oid)
					require.False(t, result.Batch.Vecs[3].HasNull())
					copyBatch, err := result.Batch.Clone(proc.Mp())
					require.NoError(t, err)
					t.Cleanup(func() { copyBatch.Clean(proc.Mp()) })
					out = append(out, copyBatch)
				}
				if tc.spill > 0 && len(rows) > 0 {
					require.Positive(t, op.OpAnalyzer.GetOpStats().SpillSize)
				}
				return out
			}
			require.Empty(t, worker(0, nil))
			a := worker(0, []row{{1, "a", "x"}, {1, "a ", "x"}, {2, "a", "x"}, {2, "a", "x "}, {0, "", "z"}})
			b := worker(1, []row{{5, "a", "x "}, {6, "a", "x"}, {5, "a", "x"}})
			previous := merge.GetChildren(0)
			merge.SetChild(colexec.NewMockOperator().WithBatchs(append(a, b...)), 0)
			defer merge.SetChild(previous, 0)
			require.NoError(t, merge.Prepare(proc))
			got := map[string]int64{}
			for {
				result, err := vm.Exec(merge, proc)
				require.NoError(t, err)
				if result.Batch == nil {
					break
				}
				v := result.Batch.Vecs
				for i, count := range vector.MustFixedColNoTypeCheck[int64](v[3]) {
					key := strings.TrimRight(v[0].GetStringAt(i), " ") + v[1].GetStringAt(i)
					require.Equal(t, key == "z", v[0].IsNull(uint64(i)))
					require.NotContains(t, got, key)
					got[key] = count
				}
			}
			require.Equal(t, want, got)
		})
	}
}
