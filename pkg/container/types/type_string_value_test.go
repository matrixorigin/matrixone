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

package types

import (
	"bytes"
	"testing"

	"github.com/stretchr/testify/require"
)

// TypeStringValue backs mo_ctl inspect dumps and MoVectorToString log lines.
// It listed vecf32/vecf64 only, so a narrow vector printed as hex bytes (or
// fell through) where vecf32 printed a readable array.
func TestTypeStringValueNarrowVectors(t *testing.T) {
	cases := []struct {
		name string
		oid  T
		buf  []byte
		want string
	}{
		{"bf16", T_array_bf16,
			ArrayToBytes[BF16](Float32ToBF16Slice([]float32{1, 2, 3})), "[1, 2, 3]"},
		{"f16", T_array_float16,
			ArrayToBytes[Float16](Float32ToFloat16Slice([]float32{1, 2, 3})), "[1, 2, 3]"},
		{"int8", T_array_int8,
			ArrayToBytes[int8]([]int8{-1, 0, 7}), "[-1, 0, 7]"},
		{"uint8", T_array_uint8,
			ArrayToBytes[uint8]([]uint8{1, 128, 255}), "[1, 128, 255]"},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			got := TypeStringValue(c.oid.ToType(), c.buf, false)
			require.Equal(t, c.want, got)
		})
	}
	// null still prints as null for these
	require.Equal(t, "null", TypeStringValue(T_array_int8.ToType(), nil, true))
}

func TestTypeStringValueBytes(t *testing.T) {
	typ := T_varchar.ToType()
	require.Equal(t, "ab", TypeStringValue(typ, []byte("ab"), false))
	require.Equal(t, "0001", TypeStringValue(typ, []byte{0, 1}, false))
	require.Len(t, TypeStringValue(typ, bytes.Repeat([]byte("x"), 501), false), 500)

	p := NewPacker()
	defer p.Close()
	p.EncodeInt64(7)
	p.EncodeStringType([]byte("k"))
	require.Equal(t, "(7,k)", TypeStringValue(typ, p.Bytes(), false, WithIsComposite{}))
	// not a tuple: falls back to the plain text
	require.Equal(t, "ab", TypeStringValue(typ, []byte("ab"), false, WithIsComposite{}))
}
