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
	"math"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/stretchr/testify/require"
)

func TestRepeatAbsorbingLimit(t *testing.T) {
	varcharLimit := RepeatResultLimit(types.T_varchar.ToType())
	blobLimit := RepeatResultLimit(types.T_blob.ToType())
	require.Equal(t, int64(types.MaxVarcharLen*4), varcharLimit)
	require.Equal(t, int64(types.MaxBlobLen), blobLimit)
	require.True(t, RepeatWithinResultLimit([]byte("x"), -1, varcharLimit))
	require.True(t, RepeatWithinResultLimit([]byte("x"), 0, varcharLimit))
	require.True(t, RepeatWithinResultLimit(nil, math.MaxInt64, varcharLimit))
	require.True(t, RepeatWithinResultLimit([]byte("ab"), varcharLimit/2, varcharLimit))
	require.False(t, RepeatWithinResultLimit([]byte("ab"), varcharLimit/2+1, varcharLimit))
	require.True(t, RepeatWithinResultLimit([]byte("ab"), varcharLimit/2+1, blobLimit))
}
