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
	"fmt"
	"math/big"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/stretchr/testify/require"
)

var (
	wideDenseMax128 = types.Decimal256FromDecimal128(types.Decimal128{B0_63: ^uint64(0), B64_127: ^uint64(0) >> 1})
	wideDenseMin128 = types.Decimal256FromDecimal128(types.Decimal128{B64_127: 1 << 63})
	// The nearest values that need more than 128 bits.
	wideDenseAboveMax128 = types.Decimal256{B64_127: 1 << 63}
	wideDenseBelowMin128 = types.Decimal256{B0_63: ^uint64(0), B64_127: ^uint64(0) >> 1, B128_191: ^uint64(0), B192_255: ^uint64(0)}
)

func decimal256BigInt(v types.Decimal256) *big.Int {
	words := []uint64{v.B192_255, v.B128_191, v.B64_127, v.B0_63}
	x := new(big.Int)
	for _, w := range words {
		x.Lsh(x, 64)
		x.Or(x, new(big.Int).SetUint64(w))
	}
	if v.Sign() {
		x.Sub(x, new(big.Int).Lsh(big.NewInt(1), 256))
	}
	return x
}

// wideDenseArg is one argument type that a Decimal256 sum state accepts.
type wideDenseArg struct {
	name    string
	typ     types.Type
	newExec func(mp *mpool.MPool, isSum bool, id int64, typ types.Type) AggFuncExec
	// toArg reports false for a value that the type cannot hold.
	toArg func(v types.Decimal256) (any, bool)
}

var wideDenseArgs = []wideDenseArg{
	{
		name: "decimal128",
		typ:  types.New(types.T_decimal128, 38, 2),
		newExec: func(mp *mpool.MPool, isSum bool, id int64, typ types.Type) AggFuncExec {
			return newSumAvgDecExec[types.Decimal128, types.Decimal256](mp, isSum, id, false, typ)
		},
		toArg: func(v types.Decimal256) (any, bool) {
			low := types.Decimal128{B0_63: v.B0_63, B64_127: v.B64_127}
			return low, types.Decimal256FromDecimal128(low) == v
		},
	},
	{
		name: "decimal256",
		typ:  types.New(types.T_decimal256, 65, 2),
		newExec: func(mp *mpool.MPool, isSum bool, id int64, typ types.Type) AggFuncExec {
			return newSumAvgDecExec[types.Decimal256, types.Decimal256](mp, isSum, id, false, typ)
		},
		toArg: func(v types.Decimal256) (any, bool) { return v, true },
	},
}

func wideDenseAggExec(t *testing.T, exec AggFuncExec) *aggExec {
	t.Helper()
	switch e := exec.(type) {
	case *sumAvgDecExec[types.Decimal128, types.Decimal256]:
		return &e.aggExec
	case *sumAvgDecExec[types.Decimal256, types.Decimal256]:
		return &e.aggExec
	}
	t.Fatalf("unexpected executor %T", exec)
	return nil
}

func requireWideDenseStateEqual(t *testing.T, actual, expected AggFuncExec) {
	t.Helper()
	a, e := wideDenseAggExec(t, actual), wideDenseAggExec(t, expected)
	// Compare the sums, not how each executor stores them.
	require.NoError(t, a.widenIfNarrow())
	require.NoError(t, e.widenIfNarrow())
	require.Equal(t, len(e.state), len(a.state))
	for c := range e.state {
		for v := range e.state[c].vecs {
			ev, av := e.state[c].vecs[v], a.state[c].vecs[v]
			require.Equal(t, ev.Length(), av.Length())
			for row := 0; row < ev.Length(); row++ {
				require.Equal(t, ev.IsNull(uint64(row)), av.IsNull(uint64(row)), "chunk %d vec %d row %d", c, v, row)
			}
			if v == 0 {
				require.Equal(t, vector.MustFixedColNoTypeCheck[types.Decimal256](ev), vector.MustFixedColNoTypeCheck[types.Decimal256](av))
			} else {
				require.Equal(t, vector.MustFixedColNoTypeCheck[int64](ev), vector.MustFixedColNoTypeCheck[int64](av))
			}
		}
	}
}

// TestWideDecimalDenseBatchMatchesRowFill compares BatchFill on a Decimal256
// state with row-by-row Fill and with exact big.Int sums, across the dense
// path's group bounds, value boundaries, nulls, constants, unmatched rows and
// Decimal256 batches that do and do not fit 128 bits.
func TestWideDecimalDenseBatchMatchesRowFill(t *testing.T) {
	const rows = 515 // two full 256-row calls and a 3-row tail
	value := func(kind string, i int) types.Decimal256 {
		switch kind {
		case "extreme":
			return []types.Decimal256{wideDenseMax128, wideDenseMin128, types.Decimal256FromInt64(-1), wideDenseMax128, types.Decimal256FromInt64(1)}[i%5]
		case "wide-at-300":
			// Rows 256..299 fit; row 300 does not, in the same call.
			if i == 300 {
				return wideDenseAboveMax128
			}
			if i == 513 {
				return wideDenseBelowMin128
			}
		case "fit-boundary":
			return []types.Decimal256{wideDenseMax128, wideDenseMin128}[i%2]
		}
		return types.Decimal256FromInt64((int64(i%19) - 9) * 123456789123)
	}
	kinds := []string{"ordinary", "nullable", "extreme", "fit-boundary", "wide-at-300", "constant", "constant-wide", "all-null"}
	for _, arg := range wideDenseArgs {
		for _, kind := range kinds {
			for _, groups := range []int{1, 4, 16, 17, 255, 256, 257} {
				for _, isSum := range []bool{true, false} {
					t.Run(fmt.Sprintf("%s/%s/groups%d/sum%v", arg.name, kind, groups, isSum), func(t *testing.T) {
						mp := mpool.MustNewZero()
						t.Cleanup(func() { defer mpool.DeleteMPool(mp); require.Zero(t, mp.CurrNB()) })

						var input *vector.Vector
						values := make([]types.Decimal256, rows)
						nulls := make([]bool, rows)
						switch kind {
						case "constant", "constant-wide":
							c := types.Decimal256FromInt64(-123456789123)
							if kind == "constant-wide" {
								c = wideDenseAboveMax128
							}
							argValue, ok := arg.toArg(c)
							if !ok {
								t.Skip("value does not fit the argument type")
							}
							var err error
							switch v := argValue.(type) {
							case types.Decimal128:
								input, err = vector.NewConstFixed(arg.typ, v, rows, mp)
							case types.Decimal256:
								input, err = vector.NewConstFixed(arg.typ, v, rows, mp)
							}
							require.NoError(t, err)
							for i := range values {
								values[i] = c
							}
						case "all-null":
							input = vector.NewConstNull(arg.typ, rows, mp)
							for i := range nulls {
								nulls[i] = true
							}
						default:
							input = vector.NewVec(arg.typ, mp)
							for i := range values {
								values[i] = value(kind, i)
								nulls[i] = kind == "nullable" && i%7 == 0
								argValue, ok := arg.toArg(values[i])
								if !ok {
									input.Free(mp)
									t.Skip("value does not fit the argument type")
								}
								switch v := argValue.(type) {
								case types.Decimal128:
									require.NoError(t, vector.AppendFixed(input, v, nulls[i], mp))
								case types.Decimal256:
									require.NoError(t, vector.AppendFixed(input, v, nulls[i], mp))
								}
							}
						}
						defer input.Free(mp)

						// Every 11th row is unmatched, and so is every row of the
						// last group, so that group stays empty.
						ids := make([]uint64, rows)
						for i := range ids {
							g := (i * 7) % groups
							if i%11 == 0 || (groups > 1 && g == groups-1) {
								continue
							}
							ids[i] = uint64(g + 1)
						}

						id := AggIdOfSum
						if !isSum {
							id = AggIdOfAvg
						}
						actual := arg.newExec(mp, isSum, id, arg.typ)
						defer actual.Free()
						expected := arg.newExec(mp, isSum, id, arg.typ)
						defer expected.Free()
						require.NoError(t, actual.GroupGrow(groups))
						require.NoError(t, expected.GroupGrow(groups))

						vectors := []*vector.Vector{input}
						for offset := 0; offset < rows; offset += 256 {
							end := min(offset+256, rows)
							require.NoError(t, actual.BatchFill(offset, ids[offset:end], vectors))
						}
						for i, g := range ids {
							if g != GroupNotMatched {
								require.NoError(t, expected.Fill(int(g)-1, i, vectors))
							}
						}
						requireWideDenseStateEqual(t, actual, expected)

						wantSums := make([]*big.Int, groups)
						wantCounts := make([]int64, groups)
						for i, g := range ids {
							if g == GroupNotMatched || nulls[i] {
								continue
							}
							if wantSums[g-1] == nil {
								wantSums[g-1] = new(big.Int)
							}
							wantSums[g-1].Add(wantSums[g-1], decimal256BigInt(values[i]))
							wantCounts[g-1]++
						}
						state := wideDenseAggExec(t, actual).state
						for g := 0; g < groups; g++ {
							x, y := g>>aggBatchSizeShift, uint64(g)&aggBatchSizeMask
							sumVec := state[x].vecs[0]
							if isSum {
								require.Equal(t, wantSums[g] == nil, sumVec.IsNull(y), "group %d", g)
							} else {
								require.Equal(t, wantCounts[g], vector.MustFixedColNoTypeCheck[int64](state[x].vecs[1])[y], "group %d", g)
							}
							if wantSums[g] != nil {
								got := vector.MustFixedColNoTypeCheck[types.Decimal256](sumVec)[y]
								require.Zero(t, wantSums[g].Cmp(decimal256BigInt(got)), "group %d: want %s, got %s", g, wantSums[g], decimal256BigInt(got))
							}
						}
					})
				}
			}
		}
	}
}

// TestWideDecimalDenseBatchCarriesIntoHighWords checks a call whose sum needs
// more than 128 bits, and the carry back to zero over later calls.
func TestWideDecimalDenseBatchCarriesIntoHighWords(t *testing.T) {
	for _, arg := range wideDenseArgs {
		for _, extreme := range []types.Decimal256{wideDenseMax128, wideDenseMin128} {
			t.Run(fmt.Sprintf("%s/%s", arg.name, decimal256BigInt(extreme)), func(t *testing.T) {
				mp := mpool.MustNewZero()
				t.Cleanup(func() { defer mpool.DeleteMPool(mp); require.Zero(t, mp.CurrNB()) })
				neg, err := types.Decimal256FromInt64(0).Sub256(extreme)
				require.NoError(t, err)
				build := func(v types.Decimal256) *vector.Vector {
					input := vector.NewVec(arg.typ, mp)
					argValue, ok := arg.toArg(v)
					if !ok {
						// -(min128) needs 129 bits: add max128 and 1 instead.
						one, _ := arg.toArg(types.Decimal256FromInt64(1))
						maxArg, _ := arg.toArg(wideDenseMax128)
						for i := 0; i < 256; i++ {
							switch m := maxArg.(type) {
							case types.Decimal128:
								require.NoError(t, vector.AppendFixed(input, m, false, mp))
								require.NoError(t, vector.AppendFixed(input, one.(types.Decimal128), false, mp))
							case types.Decimal256:
								require.NoError(t, vector.AppendFixed(input, m, false, mp))
								require.NoError(t, vector.AppendFixed(input, one.(types.Decimal256), false, mp))
							}
						}
						return input
					}
					for i := 0; i < 256; i++ {
						switch a := argValue.(type) {
						case types.Decimal128:
							require.NoError(t, vector.AppendFixed(input, a, false, mp))
						case types.Decimal256:
							require.NoError(t, vector.AppendFixed(input, a, false, mp))
						}
					}
					return input
				}
				up, down := build(extreme), build(neg)
				defer up.Free(mp)
				defer down.Free(mp)

				exec := arg.newExec(mp, true, AggIdOfSum, arg.typ)
				defer exec.Free()
				require.NoError(t, exec.GroupGrow(1))
				ones := make([]uint64, 256)
				for i := range ones {
					ones[i] = 1
				}
				require.NoError(t, exec.BatchFill(0, ones, []*vector.Vector{up}))
				sums := vector.MustFixedColNoTypeCheck[types.Decimal256](wideDenseAggExec(t, exec).state[0].vecs[0])
				want := new(big.Int).Mul(decimal256BigInt(extreme), big.NewInt(256))
				require.Zero(t, want.Cmp(decimal256BigInt(sums[0])), "want %s, got %s", want, decimal256BigInt(sums[0]))
				for offset := 0; offset < down.Length(); offset += 256 {
					require.NoError(t, exec.BatchFill(offset, ones, []*vector.Vector{down}))
				}
				require.Equal(t, types.Decimal256{}, sums[0])
			})
		}
	}
}

// TestWideDecimalDenseBatchStateOverflow checks that a call adds its exact
// subtotal to the state: a subtotal of zero cannot overflow, a positive one
// past the maximum reports it, as the general loop does.
func TestWideDecimalDenseBatchStateOverflow(t *testing.T) {
	for _, isSum := range []bool{true, false} {
		t.Run(fmt.Sprintf("sum%v", isSum), func(t *testing.T) {
			mp := mpool.MustNewZero()
			t.Cleanup(func() { defer mpool.DeleteMPool(mp); require.Zero(t, mp.CurrNB()) })
			typ := types.New(types.T_decimal256, 76, 0)
			max := types.Decimal256{B0_63: ^uint64(0), B64_127: ^uint64(0), B128_191: ^uint64(0), B192_255: ^uint64(0) >> 1}
			seedValue, err := max.Sub256(types.Decimal256FromInt64(1))
			require.NoError(t, err)
			seed := buildDecimal256Vector(t, mp, typ, nil, []types.Decimal256{seedValue})
			defer seed.Free(mp)
			balanced := buildDecimal256Vector(t, mp, typ, nil, []types.Decimal256{
				types.Decimal256FromInt64(1), types.Decimal256FromInt64(1), types.Decimal256FromInt64(-2)})
			defer balanced.Free(mp)
			over := buildDecimal256Vector(t, mp, typ, nil, []types.Decimal256{
				types.Decimal256FromInt64(1), types.Decimal256FromInt64(1)})
			defer over.Free(mp)

			id := AggIdOfSum
			if !isSum {
				id = AggIdOfAvg
			}
			exec := newSumAvgDecExec[types.Decimal256, types.Decimal256](mp, isSum, id, false, typ)
			defer exec.Free()
			require.NoError(t, exec.GroupGrow(1))
			require.NoError(t, exec.BatchFill(0, []uint64{1}, []*vector.Vector{seed}))
			require.NoError(t, exec.BatchFill(0, []uint64{1, 1, 1}, []*vector.Vector{balanced}))
			err = exec.BatchFill(0, []uint64{1, 1}, []*vector.Vector{over})
			require.ErrorContains(t, err, "Decimal256 Add overflow")
		})
	}
}
