// Copyright 2021 - 2022 Matrix Origin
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

package api

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestCheckEnforcementWireCompatibility(t *testing.T) {
	// SchemaExtra field 18 contains a CheckDef whose field 1 is "qty".
	// Pin the released bytes independently of the current generated code.
	legacy := []byte{0x92, 0x01, 0x05, 0x0a, 0x03, 'q', 't', 'y'}
	extra := MustUnmarshalTblExtra(legacy)
	require.Len(t, extra.Checks, 1)
	require.Equal(t, "qty", extra.Checks[0].Name)
	require.Empty(t, extra.NotEnforcedChecks)
	require.Equal(t, legacy, MustMarshalTblExtra(extra))

	// Disabling the check appends only field 25. Re-enabling it must
	// restore the original representation without modifying the clone.
	extra.NotEnforcedChecks = []string{"qty"}
	disabled := append(append([]byte(nil), legacy...), 0xca, 0x01, 0x03, 'q', 't', 'y')
	require.Equal(t, disabled, MustMarshalTblExtra(extra))
	snapshot := CloneExtra(MustUnmarshalTblExtra(disabled))
	extra.NotEnforcedChecks = nil
	require.Equal(t, legacy, MustMarshalTblExtra(extra))
	require.Equal(t, disabled, MustMarshalTblExtra(snapshot))
}
