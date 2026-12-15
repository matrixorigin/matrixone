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

// cBloomGolden holds the wire payloads of the inputs built in
// TestCBloomFilterMatchesCWire. They pin the layout and the probe positions
// (bloomProbe), which the C reader in cgo/xcall/usearch_search.c computes alike.
var cBloomGolden = map[string]string{
	"int8":       "58584246030000000004000000000000efcdab896745230111400118200000022800080480840040003082a10012048a00000108000089020000100000a84400042000000000001c0000402900508000012840810880800885010000000000040000040c400010003200280011002202018204c0000048080088000004008420330002082000020000a008000210001000000002000500000000000000000000",
	"int16":      "58584246030000000004000000000000efcdab89674523010802a03004008000110000804045180002102100000020400000200240000000000026004008040800380120102402000200200610101a080000082280080584040002000001600008840024200000081000080021229080000020840500080044000100808824000444000804030006000002000025004018040004002000000000000000000000",
	"int32":      "58584246030000000004000000000000efcdab896745230115400000090010000040004009140008082002080002000020000040000000858080f00080208400740000120100080004c0024389000800000000020000900020000400680010040400200000412000105022000200000041c004820440402401200300409044084400000000080001043002800000001080220000901000000000000000000000",
	"int64":      "58584246030000000004000000000000efcdab896745230180008110400402000051010001000040008400a6004c008200010200000000000010000000000420012400000a01400000204100000028800008802080000020180000030000002046000080008000825108400400000400000000821010010100000480000005200d0500081110008014000208142005200080050c088009080000000000000000",
	"decimal128": "58584246030000000004000000000000efcdab8967452301208850200205200000020080b80000100003220000000000080442400040a80048200010400401000200206144000841022408000201011000001008000010060818004100204140400001008040000020014000208036010000008a0000000010000000000a8000c40000120000000208028410928040600000804c011001040000000000000000",
	"varchar":    "58584246030000000004000000000000efcdab89674523011209400000211400883818480000039608a0200101283648a201880200010020120200002008000107a855112004260a4021400000004008004022000420040841023000251040400800c080010048400000000111602440c0081a0a421400150020601000000101410010320408000c021201010801010054a62210010201300000000000000000",
	"rawAdd":     "58584246030000000004000000000000efcdab89674523015000201505000004100a0042310600080004400888208004800001008001402000200110002042400020801804010050282000210881800080100018100a3210000000008400008028020020018040100021000060000100020008020000820000000600040200000400420820008000000000000a2881112000a000000408500000000000000000",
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
