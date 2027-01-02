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

package testutil

import (
	"sync"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	moruntime "github.com/matrixorigin/matrixone/pkg/common/runtime"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/incrservice"
	"github.com/matrixorigin/matrixone/pkg/pb/metadata"
	"github.com/stretchr/testify/require"
)

const (
	Rows = 10
)

func TestSetupAutoIncrServiceIsIdempotent(t *testing.T) {
	const sid = "testutil-auto-increment-idempotence"
	const workers = 16
	rt := moruntime.NewRuntime(metadata.ServiceType_CN, sid, nil)
	moruntime.SetupServiceBasedRuntime(sid, rt)

	results := make(chan incrservice.AutoIncrementService, workers)
	var wg sync.WaitGroup
	for range workers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			SetupAutoIncrService(sid)
			results <- incrservice.GetAutoIncrementService(sid)
		}()
	}
	wg.Wait()
	close(results)

	first := <-results
	require.NotNil(t, first)
	t.Cleanup(func() {
		first.Close()
		rt.CompareAndDeleteGlobalVariables(moruntime.AutoIncrementService, first)
	})
	for result := range results {
		require.Same(t, first, result)
	}

	SetupAutoIncrService(sid)
	require.Same(t, first, incrservice.GetAutoIncrementService(sid))
}

func TestNewBatch(t *testing.T) {
	m := mpool.MustNewZero()
	t.Cleanup(func() { mpool.DeleteMPool(m) })
	bat := NewBatch([]types.Type{types.New(types.T_int8, 0, 0)}, true, Rows, m)
	bat.Clean(m)
	require.Equal(t, int64(0), m.CurrNB())
}

func TestVector(t *testing.T) {
	m := mpool.MustNewZero()
	defer mpool.DeleteMPool(m)
	mask := make([]bool, Rows)
	mask[1], mask[Rows-1] = true, true
	for _, oid := range []types.T{
		types.T_bool, types.T_bit, types.T_int8, types.T_int16, types.T_int32, types.T_int64,
		types.T_uint8, types.T_uint16, types.T_uint32, types.T_uint64, types.T_float32, types.T_float64,
		types.T_decimal64, types.T_decimal128, types.T_date, types.T_time, types.T_datetime, types.T_timestamp,
		types.T_char, types.T_varchar, types.T_json, types.T_array_float32, types.T_array_float64,
		types.T_enum, types.T_uuid, types.T_TS, types.T_Rowid, types.T_Blockid,
	} {
		t.Run(oid.String(), func(t *testing.T) {
			typ := types.New(oid, 0, 0)
			v := NewVector(Rows, typ, m, true, nil)
			require.NotNil(t, v)
			defer v.Free(m)
			require.Equal(t, Rows, v.Length())
			require.False(t, v.HasNull())
			masked := NewVectorWithNulls(Rows, typ, m, false, mask, nil)
			require.NotNil(t, masked)
			defer masked.Free(m)
			require.Equal(t, Rows, masked.Length())
			for i, expected := range mask {
				require.Equal(t, expected, masked.IsNull(uint64(i)), "row %d", i)
			}
		})
		require.Zero(t, m.CurrNB())
	}
}

func TestExplicitVectorValues(t *testing.T) {
	m := mpool.MustNewZero()
	defer mpool.DeleteMPool(m)
	defer func() { require.Zero(t, m.CurrNB()) }()
	mask := []bool{false, true, false}
	jsonType := types.T_json.ToType()
	docs := NewVectorWithNulls(3, jsonType, m, false, mask, []string{`{"a":2}`, "invalid", `[3]`})
	require.NotNil(t, docs)
	defer docs.Free(m)
	require.Equal(t, 3, docs.Length())
	require.JSONEq(t, `{"a":2}`, types.DecodeJson(docs.GetBytesAt(0)).String())
	require.True(t, docs.IsNull(1))
	require.JSONEq(t, `[3]`, types.DecodeJson(docs.GetBytesAt(2)).String())
	require.Nil(t, NewVector(2, jsonType, m, false, []string{"true", "invalid"}))

	// Non-nil values determine the row count, even when n differs.
	ints := NewVectorWithNulls(5, types.T_int64.ToType(), m, true, mask, []int64{-7, 0, 19})
	require.NotNil(t, ints)
	defer ints.Free(m)
	require.Equal(t, []int64{-7, 0, 19}, vector.MustFixedColWithTypeCheck[int64](ints))
	require.True(t, ints.IsNull(1))
	empty := NewVector(5, types.T_float32.ToType(), m, false, []float32{})
	require.NotNil(t, empty)
	defer empty.Free(m)
	require.Zero(t, empty.Length())

	date := types.T_date.ToType()
	require.Nil(t, NewVector(2, date, m, false, []string{"2026-01-01", "invalid"}))
	dates := NewVectorWithNulls(3, date, m, false, mask, []string{"2026-01-01", "invalid", "2026-01-03"})
	require.NotNil(t, dates)
	defer dates.Free(m)
	require.True(t, dates.IsNull(1))
	require.Equal(t, "2026-01-03", vector.GetFixedAtNoTypeCheck[types.Date](dates, 2).String())
}

func TestPartialBatchReleasesColumns(t *testing.T) {
	mp, err := mpool.NewMPool(t.Name(), 1<<20, mpool.NoFixed)
	require.NoError(t, err)
	defer mpool.DeleteMPool(mp)
	require.Panics(t, func() {
		NewBatch([]types.Type{types.T_int8.ToType(), types.T_int64.ToType()}, false, 1<<17, mp)
	})
	require.Zero(t, mp.CurrNB())
}
