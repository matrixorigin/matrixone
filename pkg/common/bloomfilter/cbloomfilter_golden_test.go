// Copyright 2021 Matrix Origin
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

package bloomfilter

import (
	"encoding/hex"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/stretchr/testify/require"
)

// cBloomGolden holds wire payloads produced by the former C implementation
// (cgo/bloom.c) for the inputs built in TestCBloomFilterMatchesCWire: the Go
// filter must produce the same bytes so mixed-version CNs and the C reader in
// cgo/xcall/usearch_search.c agree on every bit.
var cBloomGolden = map[string]string{
	"int8":       "58584246030000000004000000000000efcdab896745230100200911000000008000280a11800220180102200000a02043000001041000000a045000002a208000400000100005000c0860800020880002224630000104104580008280800000010000610041010083040183020c8000000080020880540800000209080000810003000410000000000100208041000000000002080010000000000000000000",
	"int16":      "58584246030000000004000000000000efcdab8967452301100240102492800380000424042c00000004060000044800101800600418080804500008a4a00284400c02408000048002001000000001000008000000000001000021820400840400012010080000a08000400800000002000420000084008080000002000482180000404008245600138441980400000000000800204800000000000000000000",
	"int32":      "58584246030000000004000000000000efcdab8967452301000013100c00011000830000100400020010000004080000000080000400c00c04104802400801000200041010200101800000000100032800000004002540102840009210000004084c001000090080042004080805070040100000000400808202d1000000020040800000100200c00114800441058000400000100c0444200000000000000000",
	"int64":      "58584246030000000004000000000000efcdab8967452301218000100a00000c800001024080041084180404000200000a00000810402400000722001120140000801104880000028000080004000200089042280329200000c000820002180000024050000006800001009400002080220006000000000082000010081020020881601028008800401800080008010200000080004000000000000000000000",
	"decimal128": "58584246030000000004000000000000efcdab8967452301000000080040000070120110000401000800200801021080000008008080000000001000f000121000000184020224090280000100180002485840044400000009000020100000401000a81008801400200010a00001c045000c300054000020000020240000000145490100501008000180c2b40020000080600009040000000000000000000000",
	"varchar":    "58584246030000000004000000000000efcdab896745230140000402084204028008400420200c090014a088001000021802204511000483012808444000281900884488000108600210040040010022090101a000c0044002010050500001f2a00102cd0400002091001c028000000001400901020404d26100848440806104000104102400ac00a2000362a0049208a044080154040a140000000000000000",
	"rawAdd":     "58584246030000000004000000000000efcdab896745230120808000004000000000000880080c010000a0400100001000218008420004204080600001000150208010131000000229808000000100600910100000180202000000100000820220040000003204a4010e000022a8100610004080040021100040040002002084000042000000004a00000c100200580201000480200012080000000000000000",
}

func TestCBloomFilterMatchesCWire(t *testing.T) {
	mp := mpool.MustNewZero()
	const seed = 0x0123456789abcdef
	check := func(name string, bf *CBloomFilter) {
		t.Helper()
		got, err := bf.Marshal()
		require.NoError(t, err)
		require.Equal(t, cBloomGolden[name], hex.EncodeToString(got), name)

		// The C payload unmarshals and answers like the filter that built it.
		want, err := hex.DecodeString(cBloomGolden[name])
		require.NoError(t, err)
		var back CBloomFilter
		require.NoError(t, back.Unmarshal(want))
		defer back.Free()
		again, err := back.Marshal()
		require.NoError(t, err)
		require.Equal(t, want, again)
	}
	add := func(name string, typ types.Type, fill func(v *vector.Vector)) {
		v := vector.NewVec(typ, mp)
		defer v.Free(mp)
		fill(v)
		bf := NewCBloomFilterWithSeed(1024, 3, seed)
		defer bf.Free()
		bf.AddVector(v)
		check(name, bf)
		hits := bf.TestVector(v, nil)
		for i, h := range hits {
			require.Equal(t, uint8(1), h, "%s row %d", name, i)
		}
	}
	add("int8", types.T_int8.ToType(), func(v *vector.Vector) {
		for i := -20; i < 20; i++ {
			require.NoError(t, vector.AppendFixed(v, int8(i*3), false, mp))
		}
	})
	add("int16", types.T_int16.ToType(), func(v *vector.Vector) {
		for i := -20; i < 20; i++ {
			require.NoError(t, vector.AppendFixed(v, int16(i*1001), false, mp))
		}
	})
	add("int32", types.T_int32.ToType(), func(v *vector.Vector) {
		for i := -20; i < 20; i++ {
			require.NoError(t, vector.AppendFixed(v, int32(i*100003), false, mp))
		}
	})
	add("int64", types.T_int64.ToType(), func(v *vector.Vector) {
		for i := -20; i < 20; i++ {
			require.NoError(t, vector.AppendFixed(v, int64(i)*1000000007, false, mp))
		}
	})
	add("decimal128", types.T_decimal128.ToType(), func(v *vector.Vector) {
		for i := 0; i < 40; i++ {
			require.NoError(t, vector.AppendFixed(v, types.Decimal128{B0_63: uint64(i * 97), B64_127: uint64(i)}, false, mp))
		}
	})
	add("varchar", types.T_varchar.ToType(), func(v *vector.Vector) {
		for i := 0; i < 60; i++ {
			s := make([]byte, i)
			for j := range s {
				s[j] = byte('a' + (i+j)%26)
			}
			require.NoError(t, vector.AppendBytes(v, s, false, mp))
		}
	})
	bf := NewCBloomFilterWithSeed(1024, 3, seed)
	defer bf.Free()
	for n := 0; n <= 40; n++ {
		k := make([]byte, n)
		for j := range k {
			k[j] = byte(200 - j - n)
		}
		bf.Add(k)
	}
	check("rawAdd", bf)
}
