//go:build gpu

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

package aggexec

import (
	"bytes"
	"math"
	"math/rand"
	"strings"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/cuvs"
	"github.com/matrixorigin/matrixone/pkg/util/json"
	"github.com/stretchr/testify/require"
)

type vmGPUHit struct {
	id    string
	score float64
}

func vmGPUParse(t *testing.T, out string) [][]vmGPUHit {
	var raw [][][]any
	require.NoError(t, json.Unmarshal([]byte(out), &raw))
	res := make([][]vmGPUHit, len(raw))
	for q, hits := range raw {
		for _, h := range hits {
			res[q] = append(res[q], vmGPUHit{h[0].(string), h[1].(float64)})
		}
	}
	return res
}

// vmMetricOptions selects each metric.
var vmMetricOptions = []string{"", `{"metric":"cosine"}`, `{"metric":"l2sq"}`}

// vmGPURun fills an executor with the rows split over groups, merging a second executor
// that still holds rows in its tile, and returns the flushed JSON per group.
func vmGPURun(t *testing.T, mp *mpool.MPool, vt types.Type, toCell func([]float32) []byte, gpu bool,
	queries [][]float32, options string, topk, groups int, ids []int64, rows [][]float32) []string {
	q, _ := json.Marshal(queries)
	cfg := EncodeVectorMatmulConfig(int64(topk), string(q), options, gpu)
	mk := func() *vectorMatmulExec {
		exec, err := makeVectorMatmul(mp, AggIdOfVectorMatmul, false, []types.Type{types.T_int64.ToType(), vt})
		require.NoError(t, err)
		require.NoError(t, exec.GroupGrow(groups))
		require.NoError(t, exec.SetExtraInformation(cfg, 0))
		return exec.(*vectorMatmulExec)
	}
	build := func(lo, hi int) []*vector.Vector {
		idv := vector.NewVec(types.T_int64.ToType(), mp)
		vv := vector.NewVec(vt, mp)
		for i := lo; i < hi; i++ {
			require.NoError(t, vector.AppendFixed(idv, ids[i], false, mp))
			require.NoError(t, vector.AppendBytes(vv, toCell(rows[i]), false, mp))
		}
		return []*vector.Vector{idv, vv}
	}
	fill := func(exec *vectorMatmulExec, lo, hi int) {
		const batch = 1000
		for b := lo; b < hi; b += batch {
			e := min(hi, b+batch)
			vecs := build(b, e)
			grp := make([]uint64, e-b)
			for i := range grp {
				grp[i] = uint64((b+i)%groups) + 1
			}
			require.NoError(t, exec.BatchFill(0, grp, vecs))
			vmFree(mp, vecs)
		}
	}
	half := len(rows) / 2
	a, b := mk(), mk()
	defer a.Free()
	defer b.Free()
	fill(a, 0, half)
	fill(b, half, len(rows))
	if gpu {
		require.NotNil(t, a.engine)
		require.NotEmpty(t, b.tile.groups, "rows wait in the tile until a read drains it")
	}
	for g := 0; g < groups; g++ {
		require.NoError(t, a.BatchMerge(b, g, []uint64{uint64(g) + 1}))
	}

	// round trip through the intermediate result before the final flush
	var buf bytes.Buffer
	flags := make([]uint8, groups)
	for i := range flags {
		flags[i] = 1
	}
	require.NoError(t, a.SaveIntermediateResult(int64(groups), [][]uint8{flags}, &buf))
	c := mk()
	defer c.Free()
	require.NoError(t, c.UnmarshalFromReader(bytes.NewReader(buf.Bytes()), mp))
	return vmFlush(t, mp, c)
}

func TestVectorMatmulGPUMatchesCPU(t *testing.T) {
	if n, err := cuvs.GetGpuDeviceCount(); err != nil || n == 0 {
		t.Skip("no GPU")
	}
	// small tiles: several drains while filling
	saved := vectorMatmulTileBytes
	vectorMatmulTileBytes = 16 << 10
	defer func() { vectorMatmulTileBytes = saved }()
	mp := mpool.MustNewZero()
	defer func() { require.Zero(t, mp.CurrNB()) }()
	r := rand.New(rand.NewSource(20567))
	for _, format := range []types.BlockScaledFormat{types.BlockScaledMXFP8, types.BlockScaledNVFP4} {
		oid := types.T_array_float8
		if format == types.BlockScaledNVFP4 {
			oid = types.T_array_float4
		}
		toCell := func(v []float32) []byte {
			cell, err := types.AppendBlockScaled(nil, format, v)
			require.NoError(t, err)
			return cell
		}
		// one group: tiles take the GPU top-k; three groups: tiles mix groups, full scores
		for _, cs := range []struct{ dim, groups int }{{4, 1}, {4, 3}, {100, 1}, {100, 3}} {
			dim, groups := cs.dim, cs.groups
			vt := types.New(oid, int32(dim), 0)
			const nrows, topk = 5000, 7
			ids := make([]int64, nrows)
			rows := make([][]float32, nrows)
			for i := range rows {
				ids[i] = int64(i)
				rows[i] = make([]float32, dim)
				for k := range rows[i] {
					rows[i][k] = float32(r.NormFloat64())
				}
			}
			queries := make([][]float32, 3)
			for j := range queries {
				queries[j] = make([]float32, dim)
				for k := range queries[j] {
					queries[j][k] = float32(r.NormFloat64())
				}
			}
			for _, options := range vmMetricOptions {
				cpu := vmGPURun(t, mp, vt, toCell, false, queries, options, topk, groups, ids, rows)
				gpu := vmGPURun(t, mp, vt, toCell, true, queries, options, topk, groups, ids, rows)
				require.Len(t, gpu, groups)
				for g := range cpu {
					want, got := vmGPUParse(t, cpu[g]), vmGPUParse(t, gpu[g])
					require.Len(t, got, len(want))
					for q := range want {
						require.Len(t, got[q], len(want[q]))
						for i := range want[q] {
							require.InDelta(t, want[q][i].score, got[q][i].score, 1e-4*math.Max(1, math.Abs(want[q][i].score)),
								"%s %s dim %d group %d query %d rank %d", options, format, dim, g, q, i)
						}
					}
					// summation order may swap near-equal scores; the id sets of each query agree
					for q := range want {
						ws, gs := map[string]bool{}, map[string]bool{}
						for i := range want[q] {
							ws[want[q][i].id] = true
							gs[got[q][i].id] = true
						}
						require.Equal(t, ws, gs, "%s %s dim %d group %d query %d", options, format, dim, g, q)
					}
				}
			}
		}
	}
}

// TestVectorMatmulGPUPlainTypesMatchCPU runs the plain types over small integer values,
// exact in every type with many tied scores, and requires the GPU result to equal the CPU
// result byte for byte, with one group (GPU top-k with tie fallback) and three groups.
func TestVectorMatmulGPUPlainTypesMatchCPU(t *testing.T) {
	if n, err := cuvs.GetGpuDeviceCount(); err != nil || n == 0 {
		t.Skip("no GPU")
	}
	saved := vectorMatmulTileBytes
	vectorMatmulTileBytes = 16 << 10
	defer func() { vectorMatmulTileBytes = saved }()
	mp := mpool.MustNewZero()
	defer func() { require.Zero(t, mp.CurrNB()) }()
	r := rand.New(rand.NewSource(29554))
	const dim, nrows, topk = 8, 3000, 6
	ids := make([]int64, nrows)
	rows := make([][]float32, nrows)
	for i := range rows {
		ids[i] = int64(i)
		rows[i] = make([]float32, dim)
		for k := range rows[i] {
			rows[i][k] = float32(r.Intn(3))
		}
	}
	queries := [][]float32{{1, 2, 0, 1, 0, 0, 1, 2}, {1, 1, 1, 1, 1, 1, 1, 1}}
	for _, c := range vmPlainCases() {
		vt := types.New(c.oid, dim, 0)
		for _, groups := range []int{1, 3} {
			for _, options := range vmMetricOptions {
				cpu := vmGPURun(t, mp, vt, c.toCell, false, queries, options, topk, groups, ids, rows)
				gpu := vmGPURun(t, mp, vt, c.toCell, true, queries, options, topk, groups, ids, rows)
				if !strings.Contains(options, "cosine") {
					require.Equal(t, cpu, gpu, "%s %s groups %d", options, c.oid, groups)
					continue
				}
				// the CPU computes 1 - cos in float64 as cosine_distance (2.2e-16 for parallel
				// vectors), the GPU from the fp32 GEMM and returns float32: the same rows in the
				// same order, scores within float32 rounding
				require.Len(t, gpu, len(cpu))
				for g := range cpu {
					want, got := vmGPUParse(t, cpu[g]), vmGPUParse(t, gpu[g])
					require.Len(t, got, len(want))
					for q := range want {
						require.Len(t, got[q], len(want[q]))
						for i := range want[q] {
							require.Equal(t, want[q][i].id, got[q][i].id, "%s %s groups %d", options, c.oid, groups)
							require.InDelta(t, want[q][i].score, got[q][i].score, 1e-7)
						}
					}
				}
			}
		}
	}
}
