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

func TestSetupAutoIncrServicePreservesInstalledServicePerRuntime(t *testing.T) {
	const firstID = "testutil-auto-increment-existing"
	const secondID = "testutil-auto-increment-other"
	firstRuntime := moruntime.NewRuntime(metadata.ServiceType_CN, firstID, nil)
	secondRuntime := moruntime.NewRuntime(metadata.ServiceType_CN, secondID, nil)
	moruntime.SetupServiceBasedRuntime(firstID, firstRuntime)
	moruntime.SetupServiceBasedRuntime(secondID, secondRuntime)
	existing := incrservice.NewIncrService(firstID, incrservice.NewMemStore(), incrservice.Config{})
	firstRuntime.SetGlobalVariables(moruntime.AutoIncrementService, existing)
	t.Cleanup(func() {
		firstRuntime.CompareAndDeleteGlobalVariables(moruntime.AutoIncrementService, existing)
		existing.Close()
	})

	SetupAutoIncrService(firstID)
	require.Same(t, existing, incrservice.GetAutoIncrementService(firstID))
	SetupAutoIncrService(secondID)
	other := incrservice.GetAutoIncrementService(secondID)
	t.Cleanup(func() {
		secondRuntime.CompareAndDeleteGlobalVariables(moruntime.AutoIncrementService, other)
		other.Close()
	})
	require.NotSame(t, existing, other)
}

func fixturePool(t *testing.T) *mpool.MPool {
	t.Helper()
	m := mpool.MustNewZero()
	t.Cleanup(func() {
		defer mpool.DeleteMPool(m)
		require.Zero(t, m.CurrNB())
		require.Zero(t, m.OnHeapCurrNB())
	})
	return m
}

func TestNewBatchRejectsUnsupportedColumn(t *testing.T) {
	m := fixturePool(t)
	require.Panics(t, func() {
		NewBatch([]types.Type{types.T_int32.ToType(), types.T_any.ToType()}, false, Rows, m)
	})
}

func TestNewBatch(t *testing.T) {
	m := fixturePool(t)
	typs := []types.Type{types.T_int8.ToType(), types.T_varchar.ToType()}
	bat := NewBatch(typs, true, Rows, m)
	require.NotNil(t, bat)
	defer bat.Clean(m)
	withNulls := NewBatchWithNulls(typs, false, Rows, m)
	require.NotNil(t, withNulls)
	defer withNulls.Clean(m)
	for i := range typs {
		require.Zero(t, bat.Vecs[i].GetNulls().Count())
		for row := range Rows {
			require.Equal(t, row%2 == 0, withNulls.Vecs[i].IsNull(uint64(row)))
		}
	}
}

func TestVector(t *testing.T) {
	for _, oid := range []types.T{
		types.T_bool, types.T_bit, types.T_int8, types.T_int16, types.T_int32, types.T_int64,
		types.T_uint8, types.T_uint16, types.T_uint32, types.T_uint64, types.T_enum,
		types.T_date, types.T_time, types.T_datetime, types.T_timestamp, types.T_float32, types.T_float64,
		types.T_decimal64, types.T_decimal128, types.T_char, types.T_json, types.T_array_float32,
		types.T_array_float64, types.T_TS, types.T_Rowid, types.T_Blockid, types.T_uuid,
	} {
		t.Run(oid.OidString(), func(t *testing.T) {
			m := fixturePool(t)
			v := NewVector(Rows, oid.ToType(), m, true, nil)
			require.NotNil(t, v)
			defer v.Free(m)
			require.Equal(t, Rows, v.Length())
			require.Equal(t, oid, v.GetType().Oid)
		})
	}
}

func TestEnumFixtureOrigins(t *testing.T) {
	m := fixturePool(t)
	typ := types.T_enum.ToType()
	generic := NewVector(3, typ, m, false, nil)
	require.NotNil(t, generic)
	defer generic.Free(m)
	direct := NewEnumVector(3, typ, m, false, nil, nil)
	require.NotNil(t, direct)
	defer direct.Free(m)
	require.Equal(t, []types.Enum{0, 1, 2}, vector.MustFixedColWithTypeCheck[types.Enum](generic))
	require.Equal(t, []types.Enum{1, 2, 3}, vector.MustFixedColWithTypeCheck[types.Enum](direct))

	explicit := NewVectorWithNulls(3, typ, m, false, []bool{false, true}, []uint16{42, 7})
	require.NotNil(t, explicit)
	defer explicit.Free(m)
	require.Equal(t, 2, explicit.Length())
	require.Equal(t, types.Enum(42), vector.GetFixedAtNoTypeCheck[types.Enum](explicit, 0))
	require.True(t, explicit.IsNull(1))
}

func TestExplicitEmptyVector(t *testing.T) {
	m := fixturePool(t)
	v := NewVector(5, types.T_int64.ToType(), m, false, []int64{})
	require.NotNil(t, v)
	defer v.Free(m)
	require.Zero(t, v.Length())
}

func TestNewJSONVectorWithValues(t *testing.T) {
	m := fixturePool(t)
	typ := types.T_json.ToType()
	v := NewVectorWithNulls(3, typ, m, false, []bool{false, true, false},
		[]string{`{"id": 1}`, "ignored invalid JSON", `[2, 3]`})
	require.NotNil(t, v)
	defer v.Free(m)
	require.Equal(t, 3, v.Length())
	require.JSONEq(t, `{"id":1}`, types.DecodeJson(v.GetBytesAt(0)).String())
	require.True(t, v.IsNull(1))
	require.JSONEq(t, "[2,3]", types.DecodeJson(v.GetBytesAt(2)).String())
}

func TestNewVectorInvalidInputReleasesRows(t *testing.T) {
	for _, tc := range []struct {
		oid   types.T
		first string
	}{
		{types.T_json, `{"name":"a value longer than the inline limit"}`},
		{types.T_date, "2024-02-29"}, {types.T_time, "12:34:56"},
		{types.T_datetime, "2024-02-29 12:34:56"}, {types.T_timestamp, "2024-02-29 12:34:56"},
	} {
		t.Run(tc.oid.OidString(), func(t *testing.T) {
			m := fixturePool(t)
			require.Nil(t, NewVector(2, tc.oid.ToType(), m, false, []string{tc.first, "invalid"}))
		})
	}
}
