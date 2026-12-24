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
	"testing"

	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
)

// BenchmarkExactScanColumnCompare costs a column comparison, as TPC-H's
// l_commitdate < l_receiptdate (about 63% kept), on a flat block and on a
// block whose compared column is dictionary-coded (the generic path).
func BenchmarkExactScanColumnCompare(b *testing.B) {
	mp := mpool.MustNewZero()
	b.Cleanup(func() { mpool.DeleteMPool(mp) })
	dateType := types.T_date.ToType()
	typs := []types.Type{dateType, dateType}
	dates := func(value func(int) types.Date) *vector.Vector {
		v := vector.NewVec(dateType, mp)
		b.Cleanup(func() { v.Free(mp) })
		for i := range 8192 {
			if err := vector.AppendFixed(v, value(i), false, mp); err != nil {
				b.Fatal(err)
			}
		}
		return v
	}
	commit := func() *vector.Vector { return dates(func(i int) types.Date { return types.Date(9000 + (i*7919)%90) }) }
	receipt := func() *vector.Vector {
		return dates(func(i int) types.Date { return types.Date(9020 + (i*104729)%90) })
	}
	predicates := []ExactScanPredicate{{Column: 0, Against: 1, Compare: true, Type: dateType, Op: ExactScanLT}}
	b.Run("flat/8192", func(b *testing.B) {
		benchExactScan(b, mp, []*vector.Vector{commit(), receipt()}, typs, predicates, true)
	})
	b.Run("dict-generic/8192", func(b *testing.B) {
		coded := vector.NewVec(dateType, mp)
		b.Cleanup(func() { coded.Free(mp) })
		if ok, err := vector.EncodeDict(coded, receipt(), mp); err != nil || !ok {
			b.Fatalf("encode dict: %t %v", ok, err)
		}
		benchExactScan(b, mp, []*vector.Vector{commit(), coded}, typs, predicates, false)
	})
}
