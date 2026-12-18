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
	"google.golang.org/protobuf/encoding/protowire"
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

func TestCheckEnforcementWireWithMainCopyColumnOrigins(t *testing.T) {
	// Main's SchemaExtra field 24 embeds CopyColumnOrigins with physical_id=7.
	main := []byte{0xc2, 0x01, 0x02, 0x08, 0x07}
	disabled := []byte{0xca, 0x01, 0x03, 'q', 't', 'y'}
	both := append(append([]byte(nil), main...), disabled...)
	var extra SchemaExtra
	require.NoError(t, extra.Unmarshal(main))
	require.Empty(t, extra.NotEnforcedChecks)
	mainRoundTrip, err := extra.Marshal()
	require.NoError(t, err)
	require.Equal(t, main, mainRoundTrip)
	extra.Reset()
	require.NoError(t, extra.Unmarshal(both))
	require.Equal(t, []string{"qty"}, extra.NotEnforcedChecks)
	out, err := extra.Marshal()
	require.NoError(t, err)
	// Both fields are known to the merged schema and marshal in tag order.
	require.Equal(t, both, out)

	// Emulate main's dispatch independently of the 4.2 generated decoder.
	// Only field 24 is offered to the nested message decoder.
	var copyOrigins []byte
	for len(out) != 0 {
		number, typ, length := protowire.ConsumeField(out)
		require.Positive(t, length)
		if number == 24 {
			require.Equal(t, protowire.BytesType, typ)
			_, _, tagLength := protowire.ConsumeTag(out)
			copyOrigins, _ = protowire.ConsumeBytes(out[tagLength:length])
		}
		out = out[length:]
	}
	require.Equal(t, []byte{0x08, 0x07}, copyOrigins)
}
