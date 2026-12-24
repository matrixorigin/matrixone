// Copyright 2023 Matrix Origin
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

func TestAlterAutoIncrementWire(t *testing.T) {
	for _, offset := range []uint64{0, 499, ^uint64(0) - 1} {
		action := &AlterTable_Action{Action: &AlterTable_Action_AlterAutoIncrement{
			AlterAutoIncrement: &AlterTableAutoIncrement{NewOffset: offset},
		}}
		data, err := action.Marshal()
		require.NoError(t, err)
		require.Equal(t, byte(14<<3|2), data[0])
		var decoded AlterTable_Action
		require.NoError(t, decoded.Unmarshal(data))
		require.NotNil(t, decoded.GetAlterAutoIncrement())
		require.Equal(t, offset, decoded.GetAlterAutoIncrement().NewOffset)
	}
}
