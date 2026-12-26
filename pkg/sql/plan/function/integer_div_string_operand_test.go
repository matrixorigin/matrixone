// Copyright 2026 Matrix Origin
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package function

import (
	"context"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/stretchr/testify/require"
)

// DIV reads two strings, or a string and NULL, as DOUBLE, as it already does
// for a string next to a number. A FLOAT next to JSON is read as DOUBLE too.
func TestIntegerDivStringFloatJSONOperandsBind(t *testing.T) {
	ctx := context.Background()
	operands := []types.T{
		types.T_char, types.T_varchar, types.T_binary, types.T_varbinary, types.T_blob, types.T_text, types.T_any,
	}
	var pairs [][2]types.T
	for _, left := range operands {
		for _, right := range operands {
			if left != types.T_any || right != types.T_any {
				pairs = append(pairs, [2]types.T{left, right})
			}
		}
	}
	for _, float := range []types.T{types.T_float32, types.T_bf16} {
		pairs = append(pairs, [2]types.T{float, types.T_json}, [2]types.T{types.T_json, float})
	}
	for _, pair := range pairs {
		args := []types.Type{pair[0].ToType(), pair[1].ToType()}
		resolved, err := GetFunctionByName(ctx, "div", args)
		require.NoError(t, err, "%s div %s", pair[0], pair[1])
		require.True(t, resolved.needCast, "%s div %s", pair[0], pair[1])
		require.Equal(t, types.T_float64, resolved.targetTypes[0].Oid, "%s div %s", pair[0], pair[1])
		require.Equal(t, types.T_float64, resolved.targetTypes[1].Oid, "%s div %s", pair[0], pair[1])
		require.Equal(t, types.T_int64, resolved.GetReturnType().Oid, "%s div %s", pair[0], pair[1])
	}
}

// An ENUM next to a string stays refused: DIV in DOUBLE can be one too small.
func TestIntegerDivEnumStringStaysRefused(t *testing.T) {
	for _, text := range []types.T{types.T_varchar, types.T_char, types.T_text} {
		for _, args := range [][]types.Type{{types.T_enum.ToType(), text.ToType()}, {text.ToType(), types.T_enum.ToType()}} {
			_, err := GetFunctionByName(context.Background(), "div", args)
			require.Error(t, err, "%s div %s", args[0].Oid, args[1].Oid)
		}
	}
}
