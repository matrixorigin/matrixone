// Copyright 2024 Matrix Origin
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

package mergesort

import (
	"context"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/nulls"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/sort"
)

type AObjMerger interface {
	Merge(context.Context) ([]*batch.Batch, func(), []int64, error)
}

type aObjMerger[T comparable] struct {
	heap *heapSlice[T]

	df    dataFetcher[T]
	nulls []*nulls.Nulls

	bats      []*batch.BatchWithDeletes
	rowIdx    []int64
	accRowCnt []int64
	totalRows int

	toLayout []uint32
	vpool    DisposableVecPool
}

func MergeAObj(
	ctx context.Context,
	vpool DisposableVecPool,
	batches []*batch.BatchWithDeletes,
	sortKeyPos int,
	toLayout []uint32) ([]*batch.Batch, func(), []int64, error) {
	var merger AObjMerger
	typ := batches[0].Vecs[sortKeyPos].GetType()
	size := len(batches)
	if typ.IsVarlen() {
		df := &varlenaDataFetcher{
			cols: make([]struct {
				data []types.Varlena
				area []byte
			}, size),
		}
		merger = newAObjMerger(vpool, batches, sort.GenericLess[string], sortKeyPos, df, toLayout)
	} else {
		switch typ.Oid {
		case types.T_bool:
			df := &fixedDataFetcher[bool]{
				mustColFunc: vector.MustFixedColNoTypeCheck[bool],
				cols:        make([][]bool, size),
			}
			merger = newAObjMerger(vpool, batches, sort.BoolLess, sortKeyPos, df, toLayout)
		case types.T_bit:
			df := &fixedDataFetcher[uint64]{
				mustColFunc: vector.MustFixedColNoTypeCheck[uint64],
				cols:        make([][]uint64, size),
			}
			merger = newAObjMerger(vpool, batches, sort.GenericLess[uint64], sortKeyPos, df, toLayout)
		case types.T_int8:
			df := &fixedDataFetcher[int8]{
				mustColFunc: vector.MustFixedColNoTypeCheck[int8],
				cols:        make([][]int8, size),
			}
			merger = newAObjMerger(vpool, batches, sort.GenericLess[int8], sortKeyPos, df, toLayout)
		case types.T_int16:
			df := &fixedDataFetcher[int16]{
				mustColFunc: vector.MustFixedColNoTypeCheck[int16],
				cols:        make([][]int16, size),
			}
			merger = newAObjMerger(vpool, batches, sort.GenericLess[int16], sortKeyPos, df, toLayout)
		case types.T_int32:
			df := &fixedDataFetcher[int32]{
				mustColFunc: vector.MustFixedColNoTypeCheck[int32],
				cols:        make([][]int32, size),
			}
			merger = newAObjMerger(vpool, batches, sort.GenericLess[int32], sortKeyPos, df, toLayout)
		case types.T_int64:
			df := &fixedDataFetcher[int64]{
				mustColFunc: vector.MustFixedColNoTypeCheck[int64],
				cols:        make([][]int64, size),
			}
			merger = newAObjMerger(vpool, batches, sort.GenericLess[int64], sortKeyPos, df, toLayout)
		case types.T_float32:
			df := &fixedDataFetcher[float32]{
				mustColFunc: vector.MustFixedColNoTypeCheck[float32],
				cols:        make([][]float32, size),
			}
			merger = newAObjMerger(vpool, batches, sort.GenericLess[float32], sortKeyPos, df, toLayout)
		case types.T_float64:
			df := &fixedDataFetcher[float64]{
				mustColFunc: vector.MustFixedColNoTypeCheck[float64],
				cols:        make([][]float64, size),
			}
			merger = newAObjMerger(vpool, batches, sort.GenericLess[float64], sortKeyPos, df, toLayout)
		case types.T_bf16:
			df := &fixedDataFetcher[types.BF16]{
				mustColFunc: vector.MustFixedColNoTypeCheck[types.BF16],
				cols:        make([][]types.BF16, size),
			}
			merger = newAObjMerger(vpool, batches, sort.LowPrecisionLess[types.BF16], sortKeyPos, df, toLayout)
		case types.T_float16:
			df := &fixedDataFetcher[types.Float16]{
				mustColFunc: vector.MustFixedColNoTypeCheck[types.Float16],
				cols:        make([][]types.Float16, size),
			}
			merger = newAObjMerger(vpool, batches, sort.LowPrecisionLess[types.Float16], sortKeyPos, df, toLayout)
		case types.T_float8:
			df := &fixedDataFetcher[types.Float8]{
				mustColFunc: vector.MustFixedColNoTypeCheck[types.Float8],
				cols:        make([][]types.Float8, size),
			}
			merger = newAObjMerger(vpool, batches, sort.LowPrecisionLess[types.Float8], sortKeyPos, df, toLayout)
		case types.T_float4:
			df := &fixedDataFetcher[types.Float4]{
				mustColFunc: vector.MustFixedColNoTypeCheck[types.Float4],
				cols:        make([][]types.Float4, size),
			}
			merger = newAObjMerger(vpool, batches, sort.LowPrecisionLess[types.Float4], sortKeyPos, df, toLayout)
		case types.T_uint8:
			df := &fixedDataFetcher[uint8]{
				mustColFunc: vector.MustFixedColNoTypeCheck[uint8],
				cols:        make([][]uint8, size),
			}
			merger = newAObjMerger(vpool, batches, sort.GenericLess[uint8], sortKeyPos, df, toLayout)
		case types.T_uint16:
			df := &fixedDataFetcher[uint16]{
				mustColFunc: vector.MustFixedColNoTypeCheck[uint16],
				cols:        make([][]uint16, size),
			}
			merger = newAObjMerger(vpool, batches, sort.GenericLess[uint16], sortKeyPos, df, toLayout)
		case types.T_uint32:
			df := &fixedDataFetcher[uint32]{
				mustColFunc: vector.MustFixedColNoTypeCheck[uint32],
				cols:        make([][]uint32, size),
			}
			merger = newAObjMerger(vpool, batches, sort.GenericLess[uint32], sortKeyPos, df, toLayout)
		case types.T_uint64:
			df := &fixedDataFetcher[uint64]{
				mustColFunc: vector.MustFixedColNoTypeCheck[uint64],
				cols:        make([][]uint64, size),
			}
			merger = newAObjMerger(vpool, batches, sort.GenericLess[uint64], sortKeyPos, df, toLayout)
		case types.T_date:
			df := &fixedDataFetcher[types.Date]{
				mustColFunc: vector.MustFixedColNoTypeCheck[types.Date],
				cols:        make([][]types.Date, size),
			}
			merger = newAObjMerger(vpool, batches, sort.GenericLess[types.Date], sortKeyPos, df, toLayout)
		case types.T_timestamp:
			df := &fixedDataFetcher[types.Timestamp]{
				mustColFunc: vector.MustFixedColNoTypeCheck[types.Timestamp],
				cols:        make([][]types.Timestamp, size),
			}
			merger = newAObjMerger(vpool, batches, sort.GenericLess[types.Timestamp], sortKeyPos, df, toLayout)
		case types.T_datetime:
			df := &fixedDataFetcher[types.Datetime]{
				mustColFunc: vector.MustFixedColNoTypeCheck[types.Datetime],
				cols:        make([][]types.Datetime, size),
			}
			merger = newAObjMerger(vpool, batches, sort.GenericLess[types.Datetime], sortKeyPos, df, toLayout)
		case types.T_time:
			df := &fixedDataFetcher[types.Time]{
				mustColFunc: vector.MustFixedColNoTypeCheck[types.Time],
				cols:        make([][]types.Time, size),
			}
			merger = newAObjMerger(vpool, batches, sort.GenericLess[types.Time], sortKeyPos, df, toLayout)
		case types.T_enum:
			df := &fixedDataFetcher[types.Enum]{
				mustColFunc: vector.MustFixedColNoTypeCheck[types.Enum],
				cols:        make([][]types.Enum, size),
			}
			merger = newAObjMerger(vpool, batches, sort.GenericLess[types.Enum], sortKeyPos, df, toLayout)
		case types.T_year:
			df := &fixedDataFetcher[types.MoYear]{
				mustColFunc: vector.MustFixedColNoTypeCheck[types.MoYear],
				cols:        make([][]types.MoYear, size),
			}
			merger = newAObjMerger(vpool, batches, sort.GenericLess[types.MoYear], sortKeyPos, df, toLayout)
		case types.T_decimal64:
			df := &fixedDataFetcher[types.Decimal64]{
				mustColFunc: vector.MustFixedColNoTypeCheck[types.Decimal64],
				cols:        make([][]types.Decimal64, size),
			}
			merger = newAObjMerger(vpool, batches, sort.Decimal64Less, sortKeyPos, df, toLayout)
		case types.T_decimal128:
			df := &fixedDataFetcher[types.Decimal128]{
				mustColFunc: vector.MustFixedColNoTypeCheck[types.Decimal128],
				cols:        make([][]types.Decimal128, size),
			}
			merger = newAObjMerger(vpool, batches, sort.Decimal128Less, sortKeyPos, df, toLayout)
		case types.T_decimal256:
			df := &fixedDataFetcher[types.Decimal256]{
				mustColFunc: vector.MustFixedColNoTypeCheck[types.Decimal256],
				cols:        make([][]types.Decimal256, size),
			}
			merger = newAObjMerger(vpool, batches, sort.Decimal256Less, sortKeyPos, df, toLayout)
		case types.T_uuid:
			df := &fixedDataFetcher[types.Uuid]{
				mustColFunc: vector.MustFixedColNoTypeCheck[types.Uuid],
				cols:        make([][]types.Uuid, size),
			}
			merger = newAObjMerger(vpool, batches, sort.UuidLess, sortKeyPos, df, toLayout)
		case types.T_TS:
			df := &fixedDataFetcher[types.TS]{
				mustColFunc: vector.MustFixedColNoTypeCheck[types.TS],
				cols:        make([][]types.TS, size),
			}
			merger = newAObjMerger(vpool, batches, sort.TsLess, sortKeyPos, df, toLayout)
		case types.T_Rowid:
			df := &fixedDataFetcher[types.Rowid]{
				mustColFunc: vector.MustFixedColNoTypeCheck[types.Rowid],
				cols:        make([][]types.Rowid, size),
			}
			merger = newAObjMerger(vpool, batches, sort.RowidLess, sortKeyPos, df, toLayout)
		case types.T_Blockid:
			df := &fixedDataFetcher[types.Blockid]{
				mustColFunc: vector.MustFixedColNoTypeCheck[types.Blockid],
				cols:        make([][]types.Blockid, size),
			}
			merger = newAObjMerger(vpool, batches, sort.BlockidLess, sortKeyPos, df, toLayout)
		default:
			df, ok := newRawFixedDataFetcher(*typ, size)
			if !ok {
				return nil, nil, nil, moerr.NewErrUnsupportedDataType(ctx, typ)
			}
			merger = newAObjMerger(vpool, batches, df.less(), sortKeyPos, df, toLayout)
		}
	}
	return merger.Merge(ctx)
}

func newAObjMerger[T comparable](
	vpool DisposableVecPool,
	batches []*batch.BatchWithDeletes,
	lessFunc sort.LessFunc[T],
	sortKeyPos int,
	df dataFetcher[T],
	toLayout []uint32) AObjMerger {
	size := len(batches)
	m := &aObjMerger[T]{
		vpool:     vpool,
		heap:      newHeapSlice[T](size, lessFunc),
		df:        df,
		nulls:     make([]*nulls.Nulls, size),
		rowIdx:    make([]int64, size),
		accRowCnt: make([]int64, size),
		bats:      batches,
		toLayout:  toLayout,
	}

	totalRowCnt := 0
	for i, blk := range batches {
		sortKeyCol := blk.Vecs[sortKeyPos]
		m.df.mustToCol(sortKeyCol, uint32(i))
		m.nulls[i] = sortKeyCol.GetNulls()
		m.rowIdx[i] = 0
		m.accRowCnt[i] = int64(totalRowCnt)
		totalRowCnt += m.df.length(uint32(i))
	}
	m.totalRows = totalRowCnt

	return m
}

// Merge merges the batches by sort key into blocks of toLayout sizes,
// skipping deleted rows. The heap only records the output order; the columns
// are then gathered one at a time. It also returns the old → new map over the
// global row ids, -1 for deleted rows, valid until the release function is
// called.
func (am *aObjMerger[T]) Merge(ctx context.Context) ([]*batch.Batch, func(), []int64, error) {
	layoutRows := 0
	for _, size := range am.toLayout {
		layoutRows += int(size)
	}
	var order mergeOrder
	defer order.free()
	if err := order.init(am.vpool, am.accRowCnt, min(am.totalRows, layoutRows)); err != nil {
		return nil, nil, nil, err
	}

	for i := 0; i < len(am.bats); i++ {
		heapPush(am.heap, heapElem[T]{
			data:   am.df.at(uint32(i), 0),
			isNull: am.nulls[i].Contains(0),
			src:    uint32(i),
		})
	}
	for am.heap.Len() != 0 {
		select {
		case <-ctx.Done():
			return nil, nil, nil, ctx.Err()
		default:
		}
		blkIdx := am.nextPos()
		if am.bats[blkIdx].Deletes.Contains(uint64(am.rowIdx[blkIdx])) {
			// row is deleted
			am.pushNewElem(blkIdx)
			continue
		}
		if err := order.add(int(blkIdx), am.rowIdx[blkIdx]); err != nil {
			return nil, nil, nil, err
		}
		am.pushNewElem(blkIdx)
	}

	batches, releaseFs, err := order.gather(ctx, am.bats, am.toLayout, am.vpool)
	if err != nil {
		return nil, nil, nil, err
	}
	releaseAll := func() {
		for _, f := range releaseFs {
			if f != nil {
				f()
			}
		}
	}
	mapping, freeMapping, err := order.mapping(am.vpool, am.totalRows)
	if err != nil {
		releaseAll()
		return nil, nil, nil, err
	}
	return batches, func() { releaseAll(); freeMapping() }, mapping, nil
}

func (am *aObjMerger[T]) nextPos() uint32 {
	return heapPop[T](am.heap).src
}

func (am *aObjMerger[T]) pushNewElem(blkIdx uint32) bool {
	am.rowIdx[blkIdx]++
	if am.rowIdx[blkIdx] >= int64(am.df.length(blkIdx)) {
		return false
	}
	nextRow := am.rowIdx[blkIdx]
	heapPush(am.heap, heapElem[T]{
		data:   am.df.at(blkIdx, uint32(nextRow)),
		isNull: am.nulls[blkIdx].Contains(uint64(nextRow)),
		src:    blkIdx,
	})
	return true
}
