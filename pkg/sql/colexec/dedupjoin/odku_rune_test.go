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

package dedupjoin

import (
	"testing"
	"time"

	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/stretchr/testify/require"
)

// TestODKUValueEqualityRune: assigning a RuneX column its current value is
// not a change, and any other value is.
func TestODKUValueEqualityRune(t *testing.T) {
	proc := testutil.NewProcess(t)
	defer proc.Free()
	mp := proc.Mp()
	for x := int32(1); x <= types.MaxRuneLen; x++ {
		for _, varchar := range []bool{false, true} {
			typ, _ := types.NewRuneType(x, varchar, types.CharsetUTF8)
			appendText, err := vector.TextAppender(typ, types.TextParseOptions{Loc: time.UTC})
			require.NoError(t, err)
			value := func(s string, null bool) *vector.Vector {
				vec := vector.NewVec(typ, mp)
				if null {
					require.NoError(t, vector.AppendAny(vec, nil, true, mp))
				} else {
					require.NoError(t, appendText(vec, s, mp))
				}
				return vec
			}
			for _, c := range []struct {
				a, b         string
				aNull, bNull bool
				equal        bool
			}{
				{a: "a", b: "a", equal: true},
				{a: "", b: "", equal: true},
				{a: "a", b: "b"},
				{a: "a", b: "A"},
				{a: "a", b: "", equal: false},
				{a: "a", aNull: true, b: "a"},
				{aNull: true, bNull: true, equal: true},
			} {
				l, r := value(c.a, c.aNull), value(c.b, c.bNull)
				require.Equal(t, c.equal, odkuValuesEqual(l, r), "%s %q %q", typ.Oid, c.a, c.b)
				require.Equal(t, !c.equal, odkuValueChanged(l, r))
				l.Free(mp)
				r.Free(mp)
			}
		}
	}
	require.Zero(t, mp.CurrNB())
}
