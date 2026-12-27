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

package analyze

import (
	"encoding/binary"
	"math"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/pb/statsinfo"
	"github.com/stretchr/testify/require"
)

func TestIntegerDomainNormalize(t *testing.T) {
	for _, oid := range []types.T{types.T_int8, types.T_int16, types.T_int32, types.T_int64, types.T_uint8, types.T_uint16, types.T_uint32, types.T_uint64} {
		t.Run(oid.String(), func(t *testing.T) {
			d := NewIntegerDomain(oid)
			width := oid.TypeLen()
			maxKey := uint64(1)<<(8*width) - 1
			base := maxKey - 2
			var sign uint64
			if oid.IsSignedInt() {
				// -1, 0 and 1 cross the sign boundary at every width.
				sign = 1 << (8*width - 1)
				base = sign - 1
			}
			for _, k := range []uint64{base + 2, base, base + 1, base} {
				d.Observe(binary.LittleEndian.AppendUint64(nil, k^sign)[:width], false)
			}
			d.Observe(nil, true)
			require.Nil(t, d.Distribution("k", 2, 4))
			want := &statsinfo.IntegerDomain{Name: "k", Seqnum: 2, TypeId: uint32(oid), Base: base, Span: 3, Bitmap: []byte{7}, NonNullRows: 4, NullRows: 1}
			got := d.Distribution("k", 2, 5)
			require.Equal(t, want, got)
			n, ok := IntegerDomainNDV(got, 5)
			require.True(t, ok)
			require.Equal(t, uint64(3), n)
		})
	}
	require.Nil(t, NewIntegerDomain(types.T_float64))
}

func TestIntegerDomainMerge(t *testing.T) {
	makePart := func(keys ...uint64) *IntegerDomain {
		d := NewIntegerDomain(types.T_uint64)
		for _, key := range keys {
			d.Observe(binary.LittleEndian.AppendUint64(nil, key), false)
		}
		return d
	}
	for _, lo := range []uint64{1, 7, 65531, math.MaxUint64 - 65535} {
		for _, span := range []uint64{65535, 65536} {
			hi := lo + span - 1
			d := makePart(hi, lo+9, lo+6)
			nulls := makePart()
			nulls.Observe(nil, true)
			require.Nil(t, nulls.Distribution("k", 0, 1))
			d.Merge(nulls)
			d.Merge(makePart(lo, lo+9, lo+7))
			sup := d.Distribution("k", 0, 7)
			n, ok := IntegerDomainNDV(sup, 7)
			require.True(t, ok)
			require.Equal(t, uint64(5), n)
			require.Equal(t, lo, sup.Base)
			require.Equal(t, uint32(span), sup.Span)
			require.Equal(t, byte(0xc1), sup.Bitmap[0])
			for _, k := range []uint64{lo, lo + 6, lo + 7, lo + 9, hi} {
				require.True(t, IntegerDomainContains(sup, makePart(k, hi).Distribution("k", 0, 2)))
			}
			require.False(t, IntegerDomainContains(sup, makePart(lo, lo+8, hi).Distribution("k", 0, 3)))
		}
	}
	for _, part := range []*IntegerDomain{makePart(65536), makePart(0, 65536), makePart(math.MaxUint64)} {
		d := makePart(0)
		d.Merge(part)
		require.Nil(t, d.Distribution("k", 0, 2))
	}
}

func TestIntegerDomainMalformed(t *testing.T) {
	for name, breakDomain := range map[string]func(*statsinfo.IntegerDomain){
		"truncated":       func(d *statsinfo.IntegerDomain) { d.Bitmap = nil },
		"trailing":        func(d *statsinfo.IntegerDomain) { d.Bitmap[0] |= 0x80 },
		"empty":           func(d *statsinfo.IntegerDomain) { d.Span = 0 },
		"large":           func(d *statsinfo.IntegerDomain) { d.Span = 65537 },
		"missing minimum": func(d *statsinfo.IntegerDomain) { d.Bitmap[0] = 4 },
		"missing maximum": func(d *statsinfo.IntegerDomain) { d.Bitmap[0] = 1 },
		"width":           func(d *statsinfo.IntegerDomain) { d.Base = 254 },
		"overflow":        func(d *statsinfo.IntegerDomain) { d.TypeId = uint32(types.T_uint64); d.Base = math.MaxUint64 },
		"counts":          func(d *statsinfo.IntegerDomain) { d.NullRows = math.MaxUint64 },
		"ndv":             func(d *statsinfo.IntegerDomain) { d.Bitmap[0] = 7 },
		"noninteger":      func(d *statsinfo.IntegerDomain) { d.TypeId = uint32(types.T_float64) },
	} {
		t.Run(name, func(t *testing.T) {
			d := &statsinfo.IntegerDomain{Name: "k", TypeId: uint32(types.T_int8), Span: 3, Bitmap: []byte{5}, NonNullRows: 2}
			breakDomain(d)
			_, ok := IntegerDomainNDV(d, 2)
			require.False(t, ok)
		})
	}
}
