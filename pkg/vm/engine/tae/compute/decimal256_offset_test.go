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

package compute

import (
	"testing"

	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/containers"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/testutils"
	"github.com/stretchr/testify/require"
)

// GetOffsetByVal binary-searches a sorted key vector; it used to panic on a
// decimal256 (DECIMAL(p > 38)) key.
func TestGetOffsetByValDecimal256(t *testing.T) {
	keys := testutils.MockVector2(types.New(types.T_decimal256, 50, 0), 100, 0)
	defer containers.ReleaseVector(keys)

	offset, exist := GetOffsetByVal(keys, types.Decimal256{B0_63: 42}, nil)
	require.True(t, exist)
	require.Equal(t, 42, offset)
	_, exist = GetOffsetByVal(keys, types.Decimal256{B0_63: 1000}, nil)
	require.False(t, exist)
}
