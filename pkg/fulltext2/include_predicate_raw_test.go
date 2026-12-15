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

package fulltext2

import (
	"fmt"
	"math"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/stretchr/testify/require"
)

// A loaded segment tests INCLUDE and pk predicates on the stored bytes; the result
// must equal testing the decoded values on the same documents in a built segment.
func TestIncludePredicateLoadedMatchesBuilt(t *testing.T) {
	incTypes := []int32{
		int32(types.T_int8), int32(types.T_uint8), int32(types.T_int16), int32(types.T_uint16),
		int32(types.T_int32), int32(types.T_uint32), int32(types.T_int64), int32(types.T_uint64),
		int32(types.T_bit), int32(types.T_varchar), int32(types.T_char),
	}
	row := func(i int64) []any {
		if i%7 == 0 {
			return make([]any, len(incTypes)) // all NULL
		}
		s := []string{"a", "a  ", "ab", "b", "a\t", "abc"}[i%6]
		return []any{
			int8(i - 20), uint8(200 + i), int16(-300 * i), uint16(60000 + i),
			int32(-70000 * i), uint32(math.MaxUint32 - i), -i * 1e12, uint64(math.MaxUint64 - uint64(i)),
			uint64(i * 3), []byte(s), []byte(s),
		}
	}
	b := NewBuilder("raw", int32(types.T_int64), WithIncludeTypes(incTypes))
	for i := int64(1); i <= 40; i++ {
		b.SetDoc(i, []WordPos{{Word: "x", Pos: 0}}, row(i))
	}
	built, err := b.Finish()
	require.NoError(t, err)
	loaded := loadDAATTestSegment(t, built)

	specs := make([]string, 0, 65*len(incTypes)+3)
	for col := range incTypes {
		for _, op := range []string{"=", "!=", "<", "<=", ">", ">="} {
			for _, v := range []string{"0", "5", "-5", "250", "65000", "-1", "4294967290", "18446744073709551610", `"a"`, `"ab"`} {
				specs = append(specs, fmt.Sprintf(`[{"col":%d,"op":"%s","val":%s}]`, col, op, v))
			}
		}
		specs = append(specs,
			fmt.Sprintf(`[{"col":%d,"op":"is_null"}]`, col),
			fmt.Sprintf(`[{"col":%d,"op":"is_not_null"}]`, col),
			fmt.Sprintf(`[{"col":%d,"op":"between","lo":-10,"hi":210}]`, col),
			fmt.Sprintf(`[{"col":%d,"op":"in","vals":[3,201,"ab","b"]}]`, col),
			fmt.Sprintf(`[{"col":%d,"op":"prefix","val":"a"}]`, col),
		)
	}
	for _, op := range []string{"=", "<", ">="} {
		specs = append(specs, fmt.Sprintf(`[{"col":-1,"op":"%s","val":20}]`, op))
	}
	compiled := 0
	for _, spec := range specs {
		preds, err := compileIncludePredicates([]byte(spec), incTypes, int32(types.T_int64))
		if err != nil {
			continue // operand not valid for the column type
		}
		compiled++
		want := &includePredMembership{seg: built, preds: preds}
		got := &includePredMembership{seg: loaded, preds: preds}
		for ord := int64(0); ord < built.N; ord++ {
			require.Equal(t, want.Contains(ord), got.Contains(ord), "%s ord %d", spec, ord)
		}
	}
	require.Greater(t, compiled, len(incTypes)*20)

	for _, spec := range []string{`[{"col":6,"op":">=","val":-5}]`, `[{"col":9,"op":"prefix","val":"a"}]`, `[{"col":-1,"op":"<","val":20}]`} {
		preds, err := compileIncludePredicates([]byte(spec), incTypes, int32(types.T_int64))
		require.NoError(t, err)
		m := &includePredMembership{seg: loaded, preds: preds}
		allocs := testing.AllocsPerRun(100, func() {
			for ord := int64(0); ord < loaded.N; ord++ {
				m.Contains(ord)
			}
		})
		require.Zero(t, allocs, spec)
	}
}
