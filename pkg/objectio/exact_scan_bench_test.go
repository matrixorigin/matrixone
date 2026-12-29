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
	"errors"
	"fmt"
	"math/rand/v2"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/fileservice"
)

// benchExactEntry wraps v as a cached column entry for a benchmark.
func benchExactEntry(b *testing.B, v *vector.Vector) fileservice.IOEntry {
	payload, err := v.MarshalBinary()
	if err != nil {
		b.Fatal(err)
	}
	data := fileservice.NewBytes(append(EncodeIOEntryHeader(&IOEntryHeader{Type: IOET_ColData, Version: IOET_ColumnData_V2}), payload...))
	b.Cleanup(data.Release)
	if v.IsDict() {
		// The cache holds a dictionary-coded column as validated.
		return fileservice.IOEntry{CachedData: &validatedVectorCacheData{data: data}}
	}
	return fileservice.IOEntry{CachedData: data}
}

// benchExactScan times MaterializeExactScan over one block of columns,
// reusing the state and the destinations as a scan does.
func benchExactScan(b *testing.B, mp *mpool.MPool, columns []*vector.Vector, typs []types.Type,
	predicates []ExactScanPredicate, applied bool) {
	entries := make([]fileservice.IOEntry, len(columns))
	dsts := make([]*vector.Vector, len(columns))
	for i, column := range columns {
		entries[i] = benchExactEntry(b, column)
		dsts[i] = vector.NewVec(typs[i], mp)
	}
	state := NewExactScanState(NewExactScanFilter(predicates))
	b.Cleanup(func() {
		state.Close()
		for _, dst := range dsts {
			dst.Free(mp)
		}
	})
	b.ReportAllocs()
	b.ResetTimer()
	for range b.N {
		for _, dst := range dsts {
			dst.CleanOnlyData()
		}
		stats, err := MaterializeExactScan(b.Context(), entries, typs, dsts, nil, state, nil, mp)
		if err != nil {
			b.Fatal(err)
		}
		if stats.Applied != applied {
			b.Fatalf("applied %t, want %t", stats.Applied, applied)
		}
	}
}

func benchInt64Column(b *testing.B, mp *mpool.MPool, n int, value func(int) int64) *vector.Vector {
	v := vector.NewVec(types.T_int64.ToType(), mp)
	b.Cleanup(func() { v.Free(mp) })
	for i := range n {
		if err := vector.AppendFixed(v, value(i), false, mp); err != nil {
			b.Fatal(err)
		}
	}
	return v
}

// BenchmarkExactScanRoutes costs the routes the exact scan already had: a
// constant range over a full, a tiny and an empty block, and a block the
// program does not fit (a scale mismatch) copied whole for the generic path.
func BenchmarkExactScanRoutes(b *testing.B) {
	mp := mpool.MustNewZero()
	b.Cleanup(func() { mpool.DeleteMPool(mp) })
	int64Type := types.T_int64.ToType()
	typs := []types.Type{int64Type, int64Type}
	// key in [0, 1000), half kept by 250 <= key < 750.
	rangePredicates := []ExactScanPredicate{
		{Column: 0, Type: int64Type, Op: ExactScanGE, Value: 250},
		{Column: 0, Type: int64Type, Op: ExactScanLT, Value: 750},
	}
	for _, tc := range []struct {
		name string
		rows int
	}{{"const-range/8192", 8192}, {"const-range/8", 8}, {"const-range/0", 0}} {
		b.Run(tc.name, func(b *testing.B) {
			key := benchInt64Column(b, mp, tc.rows, func(i int) int64 { return int64(i*7919) % 1000 })
			payload := benchInt64Column(b, mp, tc.rows, func(i int) int64 { return int64(i) })
			benchExactScan(b, mp, []*vector.Vector{key, payload}, typs, rangePredicates, true)
		})
	}
	b.Run("generic-scale/8192", func(b *testing.B) {
		key := benchInt64Column(b, mp, 8192, func(i int) int64 { return int64(i*7919) % 1000 })
		payload := benchInt64Column(b, mp, 8192, func(i int) int64 { return int64(i) })
		scaled := types.New(types.T_decimal64, 18, 2)
		benchExactScan(b, mp, []*vector.Vector{key, payload}, typs,
			[]ExactScanPredicate{{Column: 0, Type: scaled, Op: ExactScanGE, Value: 250}}, false)
	})
	// TPC-H Q6: both orders of a date range and a dictionary range,
	// followed by a bound over another dictionary.
	date := types.T_date.ToType()
	decimal := types.New(types.T_decimal64, 15, 2)
	for _, share := range []uint64{100, 27, 15, 12, 2} {
		bench := func(b *testing.B, dictionaryFirst bool) {
			shipdate := vector.NewVec(date, mp)
			b.Cleanup(func() { shipdate.Free(mp) })
			discount, quantity := vector.NewVec(decimal, mp), vector.NewVec(decimal, mp)
			r := rand.New(rand.NewPCG(1, 2))
			for range 8192 {
				if err := errors.Join(
					vector.AppendFixed(shipdate, types.Date(r.IntN(100)), false, mp),
					vector.AppendFixed(discount, types.Decimal64(r.IntN(11)), false, mp),
					vector.AppendFixed(quantity, types.Decimal64(100*(1+r.IntN(50))), false, mp)); err != nil {
					b.Fatal(err)
				}
			}
			columns := append(make([]*vector.Vector, 0, 3), shipdate)
			for _, flat := range []*vector.Vector{discount, quantity} {
				coded := vector.NewVec(decimal, mp)
				if ok, err := vector.EncodeDict(coded, flat, mp); err != nil || !ok {
					b.Fatal(ok, err)
				}
				flat.Free(mp)
				b.Cleanup(func() { coded.Free(mp) })
				columns = append(columns, coded)
			}
			predicates := []ExactScanPredicate{
				{Column: 0, Type: date, Op: ExactScanGE, Value: 0},
				{Column: 0, Type: date, Op: ExactScanLT, Value: share},
				{Column: 1, Type: decimal, Op: ExactScanGE, Value: 5},
				{Column: 1, Type: decimal, Op: ExactScanLE, Value: 7},
				{Column: 2, Type: decimal, Op: ExactScanLT, Value: 2400},
			}
			if dictionaryFirst {
				predicates[0], predicates[2] = predicates[2], predicates[0]
				predicates[1], predicates[3] = predicates[3], predicates[1]
			}
			benchExactScan(b, mp, columns, []types.Type{date, decimal, decimal}, predicates, true)
		}
		b.Run(fmt.Sprintf("q6-dict/%d%%", share), func(b *testing.B) { bench(b, false) })
		b.Run(fmt.Sprintf("q6-dict-first/%d%%", share), func(b *testing.B) { bench(b, true) })
	}
	// One comparison with a dictionary of many entries, after a filter that
	// keeps one row: the dictionary costs more than the rows.
	for _, kept := range []int{1, 8192} {
		b.Run(fmt.Sprintf("dict163/kept%d", kept), func(b *testing.B) {
			row := benchInt64Column(b, mp, 8192, func(i int) int64 { return int64(i) })
			flat := benchInt64Column(b, mp, 8192, func(i int) int64 { return int64(i*7919) % 163 })
			coded := vector.NewVec(int64Type, mp)
			b.Cleanup(func() { coded.Free(mp) })
			if ok, err := vector.EncodeDict(coded, flat, mp); err != nil || !ok {
				b.Fatal(ok, err)
			}
			benchExactScan(b, mp, []*vector.Vector{row, coded}, typs, []ExactScanPredicate{
				{Column: 0, Type: int64Type, Op: ExactScanLT, Value: uint64(kept)},
				{Column: 1, Type: int64Type, Op: ExactScanLT, Value: 163},
			}, true)
		})
	}
	// Shapes the shared pass must not make slower: a first condition that
	// removes nothing, conditions on the column split by another column's,
	// and a preceding filter that leaves 16 rows of every 64, the most the
	// row-by-row lookup takes.
	dictShape := func(b *testing.B) (*vector.Vector, *vector.Vector) {
		row := benchInt64Column(b, mp, 8192, func(i int) int64 { return int64(i) })
		flat := benchInt64Column(b, mp, 8192, func(i int) int64 { return int64(i*7919) % 50 })
		coded := vector.NewVec(int64Type, mp)
		b.Cleanup(func() { coded.Free(mp) })
		if ok, err := vector.EncodeDict(coded, flat, mp); err != nil || !ok {
			b.Fatal(ok, err)
		}
		return row, coded
	}
	b.Run("dict50/first-keeps-all", func(b *testing.B) {
		row, coded := dictShape(b)
		benchExactScan(b, mp, []*vector.Vector{row, coded}, typs, []ExactScanPredicate{
			{Column: 1, Type: int64Type, Op: ExactScanGE, Value: 0},
			{Column: 1, Type: int64Type, Op: ExactScanLT, Value: 25},
		}, true)
	})
	b.Run("dict50/split", func(b *testing.B) {
		row, coded := dictShape(b)
		benchExactScan(b, mp, []*vector.Vector{row, coded}, typs, []ExactScanPredicate{
			{Column: 1, Type: int64Type, Op: ExactScanGE, Value: 10},
			{Column: 0, Type: int64Type, Op: ExactScanLT, Value: 8192},
			{Column: 1, Type: int64Type, Op: ExactScanLT, Value: 40},
		}, true)
	})
	b.Run("dict50/16-per-word", func(b *testing.B) {
		row := benchInt64Column(b, mp, 8192, func(i int) int64 { return int64(i % 4) })
		_, coded := dictShape(b)
		benchExactScan(b, mp, []*vector.Vector{row, coded}, typs, []ExactScanPredicate{
			{Column: 0, Type: int64Type, Op: ExactScanEQ, Value: 0},
			{Column: 1, Type: int64Type, Op: ExactScanLT, Value: 25},
		}, true)
	})
}
