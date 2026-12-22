// Copyright 2026 Matrix Origin
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package objectio

import (
	"fmt"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
)

// BenchmarkExactScanStringIn costs TPC-H Q12's l_shipmode IN ('MAIL', 'SHIP')
// (7 modes, about 29% kept) on CHAR(10) and VARCHAR(10) blocks, plain and
// dictionary-coded, with a date payload column copied for the kept rows.
func BenchmarkExactScanStringIn(b *testing.B) {
	mp := mpool.MustNewZero()
	b.Cleanup(func() { mpool.DeleteMPool(mp) })
	modes := []string{"MAIL", "SHIP", "AIR", "RAIL", "TRUCK", "REG AIR", "FOB"}
	dateType := types.T_date.ToType()
	for _, oid := range []types.T{types.T_char, types.T_varchar} {
		for _, coded := range []bool{false, true} {
			b.Run(fmt.Sprintf("%s/coded=%t/8192", oid, coded), func(b *testing.B) {
				strType := types.New(oid, 10, 0)
				shipmode := vector.NewVec(strType, mp)
				payload := vector.NewVec(dateType, mp)
				b.Cleanup(func() { shipmode.Free(mp); payload.Free(mp) })
				for i := range 8192 {
					if err := vector.AppendBytes(shipmode, []byte(modes[(i*7919)%len(modes)]), false, mp); err != nil {
						b.Fatal(err)
					}
					if err := vector.AppendFixed(payload, types.Date(i), false, mp); err != nil {
						b.Fatal(err)
					}
				}
				column := shipmode
				if coded {
					column = vector.NewVec(strType, mp)
					b.Cleanup(func() { column.Free(mp) })
					if ok, err := vector.EncodeDict(column, shipmode, mp); err != nil || !ok {
						b.Fatalf("encode dict: %t %v", ok, err)
					}
				}
				predicates := []ExactScanPredicate{{Column: 0, Type: strType, Op: ExactScanIn,
					Values: [][]byte{[]byte("MAIL"), []byte("SHIP")}, PadSpace: oid == types.T_char}}
				benchExactScan(b, mp, []*vector.Vector{column, payload}, []types.Type{strType, dateType}, predicates, true)
			})
		}
	}
}
