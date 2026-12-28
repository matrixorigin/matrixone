// Copyright 2022 Matrix Origin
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
	"context"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/stretchr/testify/require"
)

func TestJSONObjectAggIntegerKey(t *testing.T) {
	for _, key := range []types.T{types.T_int8, types.T_int64, types.T_uint64} {
		resolved, err := GetFunctionByName(context.Background(), "json_objectagg", []types.Type{key.ToType(), types.T_int64.ToType()})
		require.NoError(t, err)
		cast, ok := resolved.ShouldDoImplicitTypeCast()
		require.True(t, ok)
		require.Equal(t, types.T_varchar, cast[0].Oid)
		require.Equal(t, types.T_int64, cast[1].Oid)
	}
}
