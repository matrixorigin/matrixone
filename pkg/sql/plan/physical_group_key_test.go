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

package plan

import (
	"context"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/stretchr/testify/require"
)

func TestCompactPhysicalGroupKeysGroupingFlags(t *testing.T) {
	raw := GetColExpr(Type{Id: int32(types.T_enum), Enumvalues: "9,2"}, 1, 0)
	display, err := makeEnumOrSetDisplayValue(context.Background(), raw)
	require.NoError(t, err)
	visible := []*Expr{display, DeepCopyExpr(display), raw}
	t.Run("omitted payload cannot hash active group", func(t *testing.T) {
		groups, keys, err := CompactPhysicalGroupKeys(visible, []*Expr{display, raw, display}, []bool{false, true, false})
		require.NoError(t, err)
		require.Len(t, groups, 4)
		require.Equal(t, raw, groups[3])
		require.Equal(t, []int32{0, 3}, keys)
	})
	t.Run("active payload reuses source equality", func(t *testing.T) {
		groups, keys, err := CompactPhysicalGroupKeys(visible, []*Expr{raw, display, raw}, []bool{true, false, true})
		require.NoError(t, err)
		require.Equal(t, visible, groups)
		require.Equal(t, []int32{1, 2}, keys)
	})
	t.Run("ordinary compaction retains existing behavior", func(t *testing.T) {
		groups, keys, err := CompactPhysicalGroupKeys(visible, []*Expr{display, raw, display})
		require.NoError(t, err)
		require.Equal(t, visible, groups)
		require.Equal(t, []int32{0, 2}, keys)
	})
}
