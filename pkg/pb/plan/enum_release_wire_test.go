// Copyright 2021 Matrix Origin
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
	"testing"

	"github.com/stretchr/testify/require"
)

func TestReleasedEnumOverloadIDs(t *testing.T) {
	for _, tc := range []struct {
		name      string
		old, want int64
		arity     int
	}{
		{"_enum_display_to_index", 568 << 32, EnumDisplayToIndexFunctionID << 32, 3},
		{"percentile_disc", 568 << 32, 568 << 32, 2},
		{"cast_index_value_to_index", 307<<32 | 1, 307<<32 | 3, 3},
		{"cast_index_value_to_index", 307<<32 | 1, 307<<32 | 1, 2},
	} {
		f := &Function{Func: &ObjectRef{ObjName: tc.name, Obj: tc.old}}
		for range tc.arity {
			f.Args = append(f.Args, &Expr{})
		}
		wire, err := (&Expr{Expr: &Expr_F{F: f}}).Marshal()
		require.NoError(t, err)
		var restored Expr
		require.NoError(t, restored.Unmarshal(wire))
		require.Equal(t, tc.want, restored.GetF().Func.Obj, tc.name)
	}
}
