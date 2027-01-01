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

package function

import (
	"math/rand"
	"strings"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/stretchr/testify/require"
)

// BenchmarkStringMembership covers list sizes around the short-list limit,
// hit positions, member and probe lengths, padding, NULLs and batch sizes.
func BenchmarkStringMembership(b *testing.B) {
	codes := []string{"13", "31", "23", "29", "30", "18", "17", "11", "12", "14"}
	mixed := make([]string, 25)
	for i := range mixed {
		mixed[i] = string([]byte{byte('1' + i/10), byte('0' + i%10)})
	}
	repeated := make([]string, 1000)
	for i := range repeated {
		repeated[i] = codes[i%2]
	}
	varchar, char := types.T_varchar.ToType(), types.New(types.T_char, 15, 0)
	padded := make([]string, len(mixed))
	for i, v := range mixed {
		padded[i] = v + strings.Repeat(" ", 13)
	}
	for _, c := range []struct {
		name         string
		typ          types.Type
		list, probes []string
		rows, nulls  int
	}{
		{"seven", varchar, codes[:7], mixed, 8192, 0},
		{"members1", varchar, codes[:1], mixed, 8192, 0},
		{"members2", varchar, codes[:2], mixed, 8192, 0},
		{"members4", varchar, codes[:4], mixed, 8192, 0},
		{"members8", varchar, codes[:8], mixed, 8192, 0},
		{"members9", varchar, codes[:9], mixed, 8192, 0},
		{"miss8", varchar, codes[:8], []string{"97", "98", "99"}, 8192, 0},
		{"first", varchar, codes[:7], codes[:1], 8192, 0},
		{"last", varchar, codes[:7], codes[6:7], 8192, 0},
		{"bytes7", varchar, []string{"REG AIR", "AIR REG", "EXPRESS"}, []string{"REG AIR", "AIR RAG", "EXPRESS", "RAILWAY"}, 8192, 0},
		{"probe8", varchar, codes[:7], []string{"13345678", "99345678"}, 8192, 0},
		{"probe24", varchar, codes[:7], []string{strings.Repeat("a", 24), strings.Repeat("b", 24)}, 8192, 0},
		{"probe100", varchar, codes[:7], []string{strings.Repeat("a", 100), strings.Repeat("b", 100)}, 8192, 0},
		{"char", char, codes[:7], mixed, 8192, 0},
		{"char_padded", char, codes[:7], padded, 8192, 0},
		{"char_area", char, codes[:7], []string{"13" + strings.Repeat(" ", 28), "99" + strings.Repeat(" ", 28)}, 8192, 0},
		{"nulls10", varchar, codes[:7], mixed, 8192, 10},
		{"rows63", varchar, codes[:7], mixed, 63, 0},
		{"rows64", varchar, codes[:7], mixed, 64, 0},
		{"repeated1000", varchar, repeated, mixed, 8192, 0},
	} {
		b.Run(c.name, func(b *testing.B) {
			proc := testutil.NewProcess(b)
			list, probe := vector.NewVec(c.typ, proc.Mp()), vector.NewVec(c.typ, proc.Mp())
			defer list.Free(proc.Mp())
			defer probe.Free(proc.Mp())
			for _, v := range c.list {
				require.NoError(b, vector.AppendBytes(list, []byte(v), false, proc.Mp()))
			}
			rnd := rand.New(rand.NewSource(1))
			for range c.rows {
				null := c.nulls > 0 && rnd.Intn(c.nulls) == 0
				require.NoError(b, vector.AppendBytes(probe, []byte(c.probes[rnd.Intn(len(c.probes))]), null, proc.Mp()))
			}
			out := vector.NewFunctionResultWrapper(types.T_bool.ToType(), proc.Mp())
			defer out.Free()
			eval, args := newOpOperatorStrIn().operatorIn, []*vector.Vector{probe, list}
			b.ResetTimer()
			for b.Loop() {
				if err := out.PreExtendAndReset(c.rows); err != nil {
					b.Fatal(err)
				}
				if err := eval(args, out, proc, c.rows); err != nil {
					b.Fatal(err)
				}
			}
			b.ReportMetric(float64(b.Elapsed().Nanoseconds())/float64(b.N*c.rows), "ns/row")
		})
	}
}
