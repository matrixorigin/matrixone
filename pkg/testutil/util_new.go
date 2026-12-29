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
	"context"
	"encoding/binary"
	"math/rand"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/common/runtime"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/defines"
	"github.com/matrixorigin/matrixone/pkg/fileservice"
	"github.com/matrixorigin/matrixone/pkg/incrservice"
	"github.com/matrixorigin/matrixone/pkg/queryservice/client"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
)

type ProcOptions func(proc *process.Process)

var autoIncrServiceMu sync.Mutex

func WithMPool(pool *mpool.MPool) ProcOptions {
	return func(proc *process.Process) {
		proc.SetMPool(pool)
	}
}

func WithFileService(fs fileservice.FileService) ProcOptions {
	return func(proc *process.Process) {
		if proc.GetFileService() != nil {
			proc.GetFileService().Close(proc.Ctx)
		}
		proc.SetFileService(fs)
	}
}

func WithQueryClient(queryClient client.QueryClient) ProcOptions {
	return func(proc *process.Process) {
		proc.Base.QueryClient = queryClient
	}
}

func NewProcess(t testing.TB, opts ...ProcOptions) *process.Process {
	mp := mpool.MustNewZeroNoFixed()
	proc := NewProcessWithMPool(t, "", mp)
	for _, opt := range opts {
		opt(proc)
	}
	return proc
}

func SetupAutoIncrService(sid string) {
	autoIncrServiceMu.Lock()
	defer autoIncrServiceMu.Unlock()

	rt := runtime.ServiceRuntime(sid)
	if rt == nil {
		rt = runtime.DefaultRuntime()
		runtime.SetupServiceBasedRuntime(sid, rt)
	}
	// An auto-increment service belongs to a service runtime, not to an
	// individual Process. Replacing it for every test Process leaks the old
	// service's background workers and their caches because the runtime is the
	// only owner that could close it.
	if _, ok := rt.GetGlobalVariables(runtime.AutoIncrementService); ok {
		return
	}
	rt.SetGlobalVariables(
		runtime.AutoIncrementService,
		incrservice.NewIncrService(
			"",
			incrservice.NewMemStore(),
			incrservice.Config{}))
}

func NewProcessWithMPool(t testing.TB, sid string, mp *mpool.MPool) *process.Process {
	SetupAutoIncrService(sid)
	ctx := defines.AttachAccountId(context.Background(), catalog.System_Account)
	proc := process.NewTopProcess(
		ctx,
		mp,
		nil, // no txn client can be set
		nil, // no txn operator can be set
		NewFS(t),
		nil,
		nil,
		nil,
		nil,
		nil,
		nil,
	)
	proc.Base.Lim.Size = 1 << 20
	proc.Base.Lim.BatchRows = 1 << 20
	proc.Base.Lim.BatchSize = 1 << 20
	proc.Base.Lim.ReaderSize = 1 << 20
	proc.Base.SessionInfo.TimeZone = time.Local

	return proc
}

var NewProc = NewProcess

func NewFS(t testing.TB) *fileservice.FileServices {
	if t == nil {
		// use memory
		local, err := fileservice.NewMemoryFS(
			defines.LocalFileServiceName,
			fileservice.DisabledCacheConfig,
			nil,
		)
		if err != nil {
			panic(err)
		}
		shared, err := fileservice.NewMemoryFS(
			defines.SharedFileServiceName,
			fileservice.DisabledCacheConfig,
			nil,
		)
		if err != nil {
			panic(err)
		}
		etl, err := fileservice.NewMemoryFS(
			defines.ETLFileServiceName,
			fileservice.DisabledCacheConfig,
			nil,
		)
		if err != nil {
			panic(err)
		}
		fs, err := fileservice.NewFileServices(
			"",
			local,
			shared,
			etl,
		)
		if err != nil {
			panic(err)
		}
		return fs
	}

	// use t.TempDir
	local, err := fileservice.NewLocalFS(
		context.Background(),
		defines.LocalFileServiceName,
		t.TempDir(),
		fileservice.DisabledCacheConfig,
		nil,
	)
	if err != nil {
		panic(err)
	}
	shared, err := fileservice.NewLocalFS(
		context.Background(),
		defines.SharedFileServiceName,
		t.TempDir(),
		fileservice.DisabledCacheConfig,
		nil,
	)
	if err != nil {
		panic(err)
	}
	etl, err := fileservice.NewLocalETLFS(
		defines.ETLFileServiceName,
		t.TempDir(),
	)
	if err != nil {
		panic(err)
	}
	fs, err := fileservice.NewFileServices(
		"",
		local,
		shared,
		etl,
	)
	if err != nil {
		panic(err)
	}
	return fs
}

func NewSharedFS() fileservice.FileService {
	fs, err := fileservice.NewMemoryFS(defines.SharedFileServiceName, fileservice.DisabledCacheConfig, nil)
	if err != nil {
		panic(err)
	}
	return fs
}

func NewETLFS() fileservice.FileService {
	fs, err := fileservice.NewMemoryFS(defines.ETLFileServiceName, fileservice.DisabledCacheConfig, nil)
	if err != nil {
		panic(err)
	}
	return fs
}

func NewBatch(ts []types.Type, random bool, n int, m *mpool.MPool) (result *batch.Batch) {
	bat := batch.NewWithSize(len(ts))
	defer func() {
		if result == nil {
			bat.Clean(m)
		}
	}()
	for i, typ := range ts {
		v := NewVector(n, typ, m, random, nil)
		if v == nil {
			return nil
		}
		bat.Vecs[i] = v
		v.GetNulls().InitWithSize(n)
	}
	bat.SetRowCount(n)
	return bat
}

func NewBatchWithNulls(ts []types.Type, random bool, n int, m *mpool.MPool) *batch.Batch {
	bat := NewBatch(ts, random, n, m)
	if bat == nil {
		return nil
	}
	for _, v := range bat.Vecs {
		ns := v.GetNulls()
		for row := 0; row < n; row += 2 {
			ns.Set(uint64(row))
		}
	}
	return bat
}

func NewBatchWithVectors(vs []*vector.Vector, zs []int64) *batch.Batch {
	bat := batch.NewWithSize(len(vs))
	if len(vs) > 0 {
		bat.SetRowCount(vs[0].Length())
		bat.Vecs = vs
	}
	return bat
}

func NewVector(n int, typ types.Type, m *mpool.MPool, random bool, values any) *vector.Vector {
	return NewVectorWithNulls(n, typ, m, random, nil, values)
}

func NewVectorWithNulls(n int, typ types.Type, m *mpool.MPool, random bool, nulls []bool, values any) *vector.Vector {
	switch typ.Oid {
	case types.T_bool:
		vs, _ := values.([]bool)
		return NewBoolVector(n, typ, m, random, nulls, vs)
	case types.T_bit, types.T_uint64:
		vs, _ := values.([]uint64)
		return NewUInt64Vector(n, typ, m, random, nulls, vs)
	case types.T_int8:
		vs, _ := values.([]int8)
		return NewInt8Vector(n, typ, m, random, nulls, vs)
	case types.T_int16:
		vs, _ := values.([]int16)
		return NewInt16Vector(n, typ, m, random, nulls, vs)
	case types.T_int32:
		vs, _ := values.([]int32)
		return NewInt32Vector(n, typ, m, random, nulls, vs)
	case types.T_int64:
		vs, _ := values.([]int64)
		return NewInt64Vector(n, typ, m, random, nulls, vs)
	case types.T_uint8:
		vs, _ := values.([]uint8)
		return NewUInt8Vector(n, typ, m, random, nulls, vs)
	case types.T_uint16, types.T_enum:
		vs, _ := values.([]uint16)
		return NewUInt16Vector(n, typ, m, random, nulls, vs)
	case types.T_uint32:
		vs, _ := values.([]uint32)
		return NewUInt32Vector(n, typ, m, random, nulls, vs)
	case types.T_float32:
		vs, _ := values.([]float32)
		return NewFloat32Vector(n, typ, m, random, nulls, vs)
	case types.T_float64:
		vs, _ := values.([]float64)
		return NewFloat64Vector(n, typ, m, random, nulls, vs)
	case types.T_date:
		vs, _ := values.([]string)
		return NewDateVector(n, typ, m, random, nulls, vs)
	case types.T_time:
		vs, _ := values.([]string)
		return NewTimeVector(n, typ, m, random, nulls, vs)
	case types.T_datetime:
		vs, _ := values.([]string)
		return NewDatetimeVector(n, typ, m, random, nulls, vs)
	case types.T_timestamp:
		vs, _ := values.([]string)
		return NewTimestampVector(n, typ, m, random, nulls, vs)
	case types.T_decimal64:
		vs, _ := values.([]types.Decimal64)
		return NewDecimal64Vector(n, typ, m, random, nulls, vs)
	case types.T_decimal128:
		vs, _ := values.([]types.Decimal128)
		return NewDecimal128Vector(n, typ, m, random, nulls, vs)
	case types.T_char, types.T_varchar,
		types.T_binary, types.T_varbinary, types.T_blob, types.T_text, types.T_datalink, types.T_geometry:
		vs, _ := values.([]string)
		return NewStringVector(n, typ, m, random, nulls, vs)
	case types.T_array_float32:
		vs, _ := values.([][]float32)
		return NewArrayVector[float32](n, typ, m, random, nulls, vs)
	case types.T_array_float64:
		vs, _ := values.([][]float64)
		return NewArrayVector[float64](n, typ, m, random, nulls, vs)
	case types.T_json:
		vs, _ := values.([]string)
		return NewJsonVector(n, typ, m, random, nulls, vs)
	case types.T_TS:
		vs, _ := values.([]types.TS)
		return NewTsVector(n, typ, m, random, nulls, vs)
	case types.T_Rowid:
		vs, _ := values.([]types.Rowid)
		return NewRowidVector(n, typ, m, random, nulls, vs)
	case types.T_Blockid:
		vs, _ := values.([]types.Blockid)
		return NewBlockidVector(n, typ, m, random, nulls, vs)
	case types.T_uuid:
		vs, _ := values.([]types.Uuid)
		return NewUUIDVector(n, typ, m, random, nulls, vs)
	default:
		panic(moerr.NewInternalErrorNoCtxf("unsupport vector's type '%v", typ))
	}
}

// Keep ownership here until all rows have been constructed. Some fixture
// calls deliberately exercise invalid values or panic on an unsupported type.
func buildVector[T any](n int, typ types.Type, m *mpool.MPool, values []T, fill func(*vector.Vector) error) (result *vector.Vector) {
	v := vector.NewVec(typ)
	defer func() {
		if result == nil {
			v.Free(m)
		}
	}()
	if values != nil {
		n = len(values)
	}
	if n > 0 {
		if err := v.PreExtend(n, m); err != nil {
			return nil
		}
	}
	if err := fill(v); err != nil {
		return nil
	}
	return v
}

// Only a nil input requests generated rows. An explicit empty slice is an empty column.
func fixedVector[T any](n int, typ types.Type, m *mpool.MPool, nulls []bool, values []T, generate func(int) T) *vector.Vector {
	return buildVector(n, typ, m, values, func(v *vector.Vector) error {
		if values != nil {
			return vector.AppendFixedList(v, values, nulls, m)
		}
		if n <= 0 {
			return nil
		}
		v.SetLength(n)
		col := vector.MustFixedColWithTypeCheck[T](v)
		for i := range col {
			col[i] = generate(i)
		}
		return nil
	})
}

func fixtureIndex(i int, random bool) int {
	if random {
		return rand.Int()
	}
	return i
}

func integerVector[T types.Ints | types.UInts | types.Decimal64 | types.Date | types.Time | types.Datetime | types.Timestamp](
	n int, typ types.Type, m *mpool.MPool, random bool, nulls []bool, vs []T,
) *vector.Vector {
	return fixedVector(n, typ, m, nulls, vs, func(i int) T { return T(fixtureIndex(i, random)) })
}

func NewBoolVector(n int, typ types.Type, m *mpool.MPool, _ bool, nulls []bool, vs []bool) *vector.Vector {
	return fixedVector(n, typ, m, nulls, vs, func(i int) bool { return i%2 == 0 })
}

func NewInt8Vector(n int, typ types.Type, m *mpool.MPool, random bool, nulls []bool, vs []int8) *vector.Vector {
	return integerVector(n, typ, m, random, nulls, vs)
}

func NewInt16Vector(n int, typ types.Type, m *mpool.MPool, random bool, nulls []bool, vs []int16) *vector.Vector {
	return integerVector(n, typ, m, random, nulls, vs)
}

func NewInt32Vector(n int, typ types.Type, m *mpool.MPool, random bool, nulls []bool, vs []int32) *vector.Vector {
	return integerVector(n, typ, m, random, nulls, vs)
}

func NewInt64Vector(n int, typ types.Type, m *mpool.MPool, random bool, nulls []bool, vs []int64) *vector.Vector {
	return integerVector(n, typ, m, random, nulls, vs)
}

func NewUInt8Vector(n int, typ types.Type, m *mpool.MPool, random bool, nulls []bool, vs []uint8) *vector.Vector {
	return integerVector(n, typ, m, random, nulls, vs)
}

func NewUInt16Vector(n int, typ types.Type, m *mpool.MPool, random bool, nulls []bool, vs []uint16) *vector.Vector {
	// Generic enum fixtures are zero-based, unlike NewEnumVector.
	if typ.Oid == types.T_enum {
		return enumVector(n, typ, m, random, nulls, vs, 0)
	}
	return integerVector(n, typ, m, random, nulls, vs)
}

func NewUInt32Vector(n int, typ types.Type, m *mpool.MPool, random bool, nulls []bool, vs []uint32) *vector.Vector {
	return integerVector(n, typ, m, random, nulls, vs)
}

func NewUInt64Vector(n int, typ types.Type, m *mpool.MPool, random bool, nulls []bool, vs []uint64) *vector.Vector {
	return integerVector(n, typ, m, random, nulls, vs)
}

func NewDecimal64Vector(n int, typ types.Type, m *mpool.MPool, random bool, nulls []bool, vs []types.Decimal64) *vector.Vector {
	return integerVector(n, typ, m, random, nulls, vs)
}

func NewFloat32Vector(n int, typ types.Type, m *mpool.MPool, random bool, nulls []bool, vs []float32) *vector.Vector {
	return fixedVector(n, typ, m, nulls, vs, func(i int) float32 {
		if random {
			return rand.Float32()
		}
		return float32(i)
	})
}

func NewFloat64Vector(n int, typ types.Type, m *mpool.MPool, random bool, nulls []bool, vs []float64) *vector.Vector {
	return fixedVector(n, typ, m, nulls, vs, func(i int) float64 {
		if random {
			return rand.Float64()
		}
		return float64(i)
	})
}

func NewDecimal128Vector(n int, typ types.Type, m *mpool.MPool, random bool, nulls []bool, vs []types.Decimal128) *vector.Vector {
	return fixedVector(n, typ, m, nulls, vs, func(i int) types.Decimal128 {
		return types.Decimal128{B0_63: uint64(fixtureIndex(i, random))}
	})
}

func NewTsVector(n int, typ types.Type, m *mpool.MPool, _ bool, nulls []bool, vs []types.TS) *vector.Vector {
	return fixedVector(n, typ, m, nulls, vs, func(i int) types.TS { return types.BuildTS(int64(i), 0) })
}

func NewRowidVector(n int, typ types.Type, m *mpool.MPool, _ bool, nulls []bool, vs []types.Rowid) *vector.Vector {
	return fixedVector(n, typ, m, nulls, vs, func(i int) types.Rowid {
		var id types.Rowid
		binary.LittleEndian.PutUint64(id[len(id)/2:], uint64(i))
		return id
	})
}

func NewBlockidVector(n int, typ types.Type, m *mpool.MPool, _ bool, nulls []bool, vs []types.Blockid) *vector.Vector {
	return fixedVector(n, typ, m, nulls, vs, func(i int) types.Blockid {
		var id types.Blockid
		binary.LittleEndian.PutUint64(id[len(id)/2:], uint64(i))
		return id
	})
}

func NewUUIDVector(n int, typ types.Type, m *mpool.MPool, random bool, nulls []bool, vs []types.Uuid) *vector.Vector {
	return fixedVector(n, typ, m, nulls, vs, func(int) types.Uuid {
		id := types.Uuid{'a'}
		if random {
			id[0] += byte(rand.Intn(8))
		}
		return id
	})
}

func NewEnumVector(n int, typ types.Type, m *mpool.MPool, random bool, nulls []bool, vs []uint16) *vector.Vector {
	return enumVector(n, typ, m, random, nulls, vs, 1)
}

func enumVector(n int, typ types.Type, m *mpool.MPool, random bool, nulls []bool, vs []uint16, first int) *vector.Vector {
	if vs == nil {
		return fixedVector(n, typ, m, nil, nil, func(i int) types.Enum {
			return types.Enum(fixtureIndex(i+first, random))
		})
	}
	return buildVector(n, typ, m, vs, func(v *vector.Vector) error {
		for i, value := range vs {
			if err := vector.AppendFixed(v, types.Enum(value), nulls != nil && nulls[i], m); err != nil {
				return err
			}
		}
		return nil
	})
}

func temporalVector[T types.Date | types.Time | types.Datetime | types.Timestamp](
	n int, typ types.Type, m *mpool.MPool, random bool, nulls []bool, vs []string, parse func(string) (T, error),
) *vector.Vector {
	if vs == nil {
		return integerVector[T](n, typ, m, random, nil, nil)
	}
	return buildVector(n, typ, m, vs, func(v *vector.Vector) error {
		for i, text := range vs {
			isNull := nulls != nil && nulls[i]
			var value T
			if !isNull {
				var err error
				value, err = parse(text)
				if err != nil {
					return err
				}
			}
			if err := vector.AppendFixed(v, value, isNull, m); err != nil {
				return err
			}
		}
		return nil
	})
}

func NewDateVector(n int, typ types.Type, m *mpool.MPool, random bool, nulls []bool, vs []string) *vector.Vector {
	return temporalVector(n, typ, m, random, nulls, vs, types.ParseDateCast)
}

func NewTimeVector(n int, typ types.Type, m *mpool.MPool, random bool, nulls []bool, vs []string) *vector.Vector {
	return temporalVector(n, typ, m, random, nulls, vs, func(text string) (types.Time, error) {
		return types.ParseTime(text, 6)
	})
}

func NewDatetimeVector(n int, typ types.Type, m *mpool.MPool, random bool, nulls []bool, vs []string) *vector.Vector {
	return temporalVector(n, typ, m, random, nulls, vs, func(text string) (types.Datetime, error) {
		return types.ParseDatetime(text, 6)
	})
}

func NewTimestampVector(n int, typ types.Type, m *mpool.MPool, random bool, nulls []bool, vs []string) *vector.Vector {
	return temporalVector(n, typ, m, random, nulls, vs, func(text string) (types.Timestamp, error) {
		return types.ParseTimestamp(time.Local, text, 6)
	})
}

func NewStringVector(n int, typ types.Type, m *mpool.MPool, random bool, nulls []bool, vs []string) *vector.Vector {
	return buildVector(n, typ, m, vs, func(v *vector.Vector) error {
		if vs != nil {
			return vector.AppendStringList(v, vs, nulls, m)
		}
		var buf [20]byte
		for i := range n {
			data := strconv.AppendInt(buf[:0], int64(fixtureIndex(i, random)), 10)
			if err := vector.AppendBytes(v, data, false, m); err != nil {
				return err
			}
		}
		return nil
	})
}

func NewArrayVector[T types.RealNumbers](n int, typ types.Type, m *mpool.MPool, random bool, nulls []bool, vs [][]T) *vector.Vector {
	return buildVector(n, typ, m, vs, func(v *vector.Vector) error {
		if vs != nil {
			return vector.AppendArrayList(v, vs, nulls, m)
		}
		for i := range n {
			index := fixtureIndex(i, random)
			if err := vector.AppendArray(v, []T{T(index), T(index + 1)}, false, m); err != nil {
				return err
			}
		}
		return nil
	})
}

func NewJsonVector(n int, typ types.Type, m *mpool.MPool, _ bool, nulls []bool, vs []string) *vector.Vector {
	return buildVector(n, typ, m, vs, func(v *vector.Vector) error {
		if vs == nil {
			if n <= 0 {
				return nil
			}
			data, err := encodeJSON(`{"a":1}`)
			if err != nil {
				return err
			}
			for range n {
				if err := vector.AppendBytes(v, data, false, m); err != nil {
					return err
				}
			}
			return nil
		}
		for i, text := range vs {
			isNull := nulls != nil && nulls[i]
			var data []byte
			if !isNull {
				var err error
				data, err = encodeJSON(text)
				if err != nil {
					return err
				}
			}
			if err := vector.AppendBytes(v, data, isNull, m); err != nil {
				return err
			}
		}
		return nil
	})
}

func encodeJSON(text string) ([]byte, error) {
	value, err := types.ParseStringToByteJson(text)
	if err != nil {
		return nil, err
	}
	return value.Marshal()
}

func NewRegMsg(bat *batch.Batch) *process.RegisterMessage {
	return &process.RegisterMessage{
		Batch: bat,
		Err:   nil,
	}
}
