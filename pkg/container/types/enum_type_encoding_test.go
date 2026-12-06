// Copyright 2026 Matrix Origin
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package types

import (
	"encoding/binary"
	"reflect"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/stretchr/testify/require"
)

func TestEnumTypeEncoding(t *testing.T) {
	require.Equal(t, uintptr(16), reflect.TypeOf(Type{}).Size())
	typ := T_enum.ToType()
	typ.Charset = CharsetUTF8MB4Bin
	require.NoError(t, typ.SetEnumEncoding(EnumEncodingFramed))

	// These bytes are the 4.2 layout, independently specified at the native
	// and protobuf type boundaries. They are not a released 4.2.10 fixture.
	native := []byte{66, 2, 0, 1, 2, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0}
	wire := []byte{0, 66, 0, 2, 0, 0, 0, 1, 0, 0, 0, 4, 0, 0, 0, 0, 0, 0, 0, 0}
	require.Equal(t, native, EncodeType(&typ))
	got, err := DecodeTypeChecked(native)
	require.NoError(t, err)
	require.Equal(t, typ, got)
	encoded, err := typ.Marshal()
	require.NoError(t, err)
	require.Equal(t, wire, encoded)
	var decoded Type
	require.NoError(t, decoded.Unmarshal(wire))
	require.Equal(t, typ, decoded)
	require.True(t, typ.Eq(T_enum.ToType()))

	for _, bad := range []uint16{2, 256, 257, 65535} {
		corrupt := append([]byte(nil), wire...)
		binary.BigEndian.PutUint16(corrupt[6:8], bad)
		before := decoded
		require.Error(t, decoded.Unmarshal(corrupt))
		require.Equal(t, before, decoded)
	}
	invalid := append([]byte(nil), native...)
	invalid[3] = 2
	_, err = DecodeTypeChecked(invalid)
	require.Error(t, err)
	text := T_varchar.ToType()
	require.Error(t, text.SetEnumEncoding(EnumEncodingFramed))
}

func TestEnumPlanEncoding(t *testing.T) {
	typ := T_enum.ToType()
	typ.Charset = CharsetUTF8MB4Bin
	require.NoError(t, typ.SetEnumEncoding(EnumEncodingFramed))
	planned := typ.PlanType()
	planned.Enumvalues = "2#3:a,b1:c"
	// The field numbers and payload match a 4.2 plan.Type. In particular,
	// field 8 is encoding, while field 15 is the lookup collation.
	want := append([]byte{8, 66, 58, 10}, []byte("2#3:a,b1:c")...)
	want = append(want, 64, 1, 120, 2)
	wire, err := planned.Marshal()
	require.NoError(t, err)
	require.Equal(t, want, wire)
	var decoded plan.Type
	require.NoError(t, decoded.Unmarshal(wire))
	restored, err := TypeFromPlan(decoded)
	require.NoError(t, err)
	require.Equal(t, typ, restored)

	for _, bad := range []plan.Type{
		{Id: int32(T_enum), Charset: 2},
		{Id: int32(T_enum), Charset: 257},
		{Id: int32(T_enum), Charset: 1, EnumCollation: 259},
		{Id: int32(T_enum), Charset: 1, CollationVersion: 1},
		{Id: int32(T_varchar), EnumCollation: 3},
	} {
		_, err = TypeFromPlan(bad)
		require.Error(t, err)
	}
}
