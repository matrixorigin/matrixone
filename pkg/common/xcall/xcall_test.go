// Copyright 2026 Matrix Origin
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

package xcall

import (
	"context"
	"encoding/binary"
	"fmt"
	"runtime"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
)

// mustLoad loads the SDK make built in the source tree. A missing SDK fails
// the test rather than skipping it, so CI cannot pass without one.
func mustLoad(t *testing.T) {
	t.Helper()
	require.NoError(t, Load(SourceTreeSDKPath()), "build it with make (cgo/xcall)")
	require.True(t, Loaded())
}

func TestLayout(t *testing.T) {
	size, typSize, off := Layout()
	require.Equal(t, uintptr(128), size)
	require.Equal(t, uintptr(16), typSize)
	for name, want := range map[string]uintptr{
		"typ": 8, "data": 24, "data_len": 32, "area": 40, "area_len": 48, "length": 56,
		"nulls": 64, "nulls_len": 72, "flags": 80, "data_cap": 88, "area_cap": 96,
		"nulls_cap": 104, "reserved": 112,
	} {
		require.Equal(t, want, off[name], name)
	}
	// XCType is types.Type byte for byte.
	typ := types.New(types.T_decimal128, 38, 4)
	b := types.EncodeType(&typ)
	require.Len(t, b, 16)
	require.Equal(t, uint8(types.T_decimal128), b[0])
	require.Equal(t, uint32(16), binary.NativeEndian.Uint32(b[4:]))
	require.Equal(t, uint32(38), binary.NativeEndian.Uint32(b[8:]))
	require.Equal(t, uint32(4), binary.NativeEndian.Uint32(b[12:]))
	require.Equal(t, int64(vector.FLAT), ClassFlat)
	require.Equal(t, int64(vector.CONSTANT), ClassConst)
	require.Equal(t, int64(vector.DICT), ClassDict)
}

func TestLoad(t *testing.T) {
	mustLoad(t)
	// A second Load is a no-op, even of a bad path.
	require.NoError(t, Load("/nonexistent/xcall_sdk.so"))
	require.NotZero(t, Runtimes()&RuntimeC)

	_, err := Lookup("no_such_function", "C")
	require.ErrorContains(t, err, "xcall function no_such_function is not available for runtime C")
	if Runtimes()&RuntimeCUDA == 0 {
		_, err = Lookup("l2distance_f32", "CUDA")
		require.ErrorContains(t, err, "not available for runtime CUDA")
	}
	_, err = Lookup("l2distance_f32", "OPENCL")
	require.ErrorContains(t, err, "unsupported xcall runtime")

	f, err := Lookup("test_fail", "")
	require.NoError(t, err)
	require.Equal(t, "XCall_test_fail", f.Name())
	err = callOnce(f, nil, nil)
	require.ErrorContains(t, err, "xcall XCall_test_fail failed (99): test failure: injected detail")

	l2, err := Lookup("l2distance_f32", "")
	require.NoError(t, err)
	err = callOnce(l2, nil, nil)
	require.ErrorContains(t, err, "xcall XCall_l2distance_f32 failed (1): wrong number of arguments")
	require.NotContains(t, err.Error(), "injected detail")
}

// callOnce calls f over in and out as a new instance, which it closes; out
// stays the caller's to free.
func callOnce(f Func, in, out []Vector) error {
	n := NewNative(f)
	defer n.Reset()
	return n.Call(context.Background(), in, out)
}

func TestABIMismatch(t *testing.T) {
	var info abiInfo
	require.Error(t, checkABI(&info))
}

// The not-loaded error names the reason.
func TestNotLoadedError(t *testing.T) {
	sdk.mu.Lock()
	saved := sdk.err
	sdk.err = fmt.Errorf("no such file")
	err := notLoaded()
	sdk.err = saved
	sdk.mu.Unlock()
	require.ErrorContains(t, err, "xcall sdk not loaded: no such file")
}

type valueGen func(i int) (val any, null bool)

func buildVec(t *testing.T, typ types.Type, n int, gen valueGen, mp *mpool.MPool) *vector.Vector {
	v := vector.NewVec(typ, mp)
	for i := 0; i < n; i++ {
		val, null := gen(i)
		var err error
		switch x := val.(type) {
		case int64:
			err = vector.AppendFixed(v, x, null, mp)
		case int32:
			err = vector.AppendFixed(v, x, null, mp)
		case types.Decimal128:
			err = vector.AppendFixed(v, x, null, mp)
		case []byte:
			err = vector.AppendBytes(v, x, null, mp)
		default:
			t.Fatalf("unsupported %T", val)
		}
		require.NoError(t, err)
	}
	return v
}

// copyThrough runs XCall_test_copy over src and returns the output.
func copyThrough(t *testing.T, f Func, src *vector.Vector, out []Vector) {
	in := make([]Vector, 1)
	keep := in[0].SetInput(src)
	out[0].SetOutput(*src.GetType(), src.Length())
	require.NoError(t, callOnce(f, in, out))
	runtime.KeepAlive(keep)
}

func requireSame(t *testing.T, want *vector.Vector, got *Vector, n int) {
	t.Helper()
	require.Equal(t, int64(n), got.Length)
	require.Equal(t, ClassFlat, got.Cls)
	typ := want.GetType()
	data := got.DataBytes()
	for i := 0; i < n; i++ {
		require.Equal(t, want.IsNull(uint64(i)), got.IsNull(i), "row %d null", i)
		if want.IsNull(uint64(i)) {
			continue
		}
		if typ.IsVarlen() {
			var vl types.Varlena
			copy(vl[:], data[i*types.VarlenaSize:])
			require.Equal(t, string(want.GetBytesAt(i)), string(vl.GetByteSlice(got.AreaBytes())), "row %d", i)
		} else {
			sz := typ.TypeSize()
			require.Equal(t, want.GetRawBytesAt(i), data[i*sz:(i+1)*sz], "row %d", i)
		}
	}
}

// Every input class (FLAT, CONST, CONST NULL, DICT) of fixed and varlena
// types decodes through the C accessors.
func TestDecodeClasses(t *testing.T) {
	mustLoad(t)
	f, err := Lookup("test_copy", "C")
	require.NoError(t, err)
	mp := mpool.MustNewZero()

	long := strings.Repeat("x", 40)
	strGen := func(i int) (any, bool) {
		return []byte(fmt.Sprintf("%s-%d", []string{"s", long}[i%2], i%3)), i%11 == 0
	}
	gens := []struct {
		name string
		typ  types.Type
		gen  valueGen
	}{
		{"int64", types.T_int64.ToType(), func(i int) (any, bool) { return int64(i % 5), i%7 == 0 }},
		{"int32 no nulls", types.T_int32.ToType(), func(i int) (any, bool) { return int32(i % 4), false }},
		{"decimal128", types.New(types.T_decimal128, 38, 2),
			func(i int) (any, bool) { return types.Decimal128{B0_63: uint64(i % 3)}, i%5 == 0 }},
		{"varchar", types.T_varchar.ToType(), strGen},
		{"vecf32", types.New(types.T_array_float32, 4, 0), func(i int) (any, bool) {
			return types.ArrayToBytes([]float32{float32(i % 3), 1, 2, 3}), i%13 == 0
		}},
	}
	for _, g := range gens {
		t.Run(g.name, func(t *testing.T) {
			out := make([]Vector, 1)
			defer FreeVecs(out)

			// FLAT, and a window of it whose nulls are a shifted bitmap.
			n := 1000
			flat := buildVec(t, g.typ, n, g.gen, mp)
			defer flat.Free(mp)
			copyThrough(t, f, flat, out)
			requireSame(t, flat, &out[0], n)

			w, err := flat.Window(3, 500)
			require.NoError(t, err)
			copyThrough(t, f, w, out)
			requireSame(t, w, &out[0], 497)

			// DICT.
			dict := vector.NewVec(g.typ, mp)
			defer dict.Free(mp)
			ok, err := vector.EncodeDict(dict, flat, mp)
			require.NoError(t, err)
			require.True(t, ok)
			require.True(t, dict.IsDict())
			copyThrough(t, f, dict, out)
			require.True(t, dict.IsDict(), "the call must not flatten")
			requireSame(t, flat, &out[0], n)

			// CONST and CONST NULL.
			row := 1
			require.False(t, flat.IsNull(uint64(row)))
			var constv *vector.Vector
			if g.typ.IsVarlen() {
				constv, err = vector.NewConstBytes(g.typ, flat.GetBytesAt(row), 37, mp)
				require.NoError(t, err)
			} else {
				constv, err = flat.CloneWindow(row, row+1, mp)
				require.NoError(t, err)
				constv.ToConst()
				constv.SetLength(37)
			}
			require.True(t, constv.IsConst())
			copyThrough(t, f, constv, out)
			for r := 0; r < 37; r++ {
				require.False(t, out[0].IsNull(r))
			}
			for r := 0; r < 37; r++ {
				if g.typ.IsVarlen() {
					var vl types.Varlena
					copy(vl[:], out[0].DataBytes()[r*types.VarlenaSize:])
					require.Equal(t, string(flat.GetBytesAt(row)), string(vl.GetByteSlice(out[0].AreaBytes())))
				} else {
					sz := g.typ.TypeSize()
					require.Equal(t, flat.GetRawBytesAt(row), out[0].DataBytes()[r*sz:(r+1)*sz])
				}
			}
			constv.Free(mp)
			cn := vector.NewConstNull(g.typ, 9, mp)
			copyThrough(t, f, cn, out)
			for r := 0; r < 9; r++ {
				require.True(t, out[0].IsNull(r))
			}
			cn.Free(mp)
		})
	}
	require.Zero(t, mp.CurrNB())
}

// Output buffers are reused, grown, and fully rewritten each call.
func TestOutputReuse(t *testing.T) {
	mustLoad(t)
	f, err := Lookup("test_copy", "C")
	require.NoError(t, err)
	mp := mpool.MustNewZero()
	out := make([]Vector, 1)

	small := buildVec(t, types.T_varchar.ToType(), 10, func(i int) (any, bool) {
		return []byte(strings.Repeat("a", 30)), i == 3
	}, mp)
	copyThrough(t, f, small, out)
	requireSame(t, small, &out[0], 10)
	firstCap := out[0].DataCap
	require.NotZero(t, RetainedBytes(out))

	// More rows, longer strings: the SDK reallocates.
	big := buildVec(t, types.T_varchar.ToType(), 2000, func(i int) (any, bool) {
		return []byte(strings.Repeat("b", 100+i%7)), false
	}, mp)
	copyThrough(t, f, big, out)
	requireSame(t, big, &out[0], 2000)
	require.Greater(t, out[0].DataCap, firstCap)
	require.False(t, out[0].HasNulls(), "nulls of the previous batch must not survive")

	// Fewer rows again: the buffers are reused, not shrunk.
	bigCap := out[0].DataCap
	copyThrough(t, f, small, out)
	requireSame(t, small, &out[0], 10)
	require.Equal(t, bigCap, out[0].DataCap)

	FreeVecs(out)
	require.Equal(t, Vector{}, out[0])
	require.Zero(t, RetainedBytes(out))
	FreeVecs(out) // a zeroed vector is a no-op

	small.Free(mp)
	big.Free(mp)
	require.Zero(t, mp.CurrNB())
}

// An output passed back as the input: *x = *x + 1.
func TestAliasing(t *testing.T) {
	mustLoad(t)
	f, err := Lookup("test_inc_i64", "C")
	require.NoError(t, err)
	mp := mpool.MustNewZero()
	n := 300
	src := buildVec(t, types.T_int64.ToType(), n, func(i int) (any, bool) { return int64(i), i%9 == 0 }, mp)
	defer src.Free(mp)

	x := make([]Vector, 1)
	defer FreeVecs(x)
	in := make([]Vector, 1)
	keep := in[0].SetInput(src)
	x[0].SetOutput(types.T_int64.ToType(), n)
	require.NoError(t, callOnce(f, in, x))
	runtime.KeepAlive(keep)

	// Now x is both input and output, three more times.
	for k := 0; k < 3; k++ {
		x[0].SetOutput(types.T_int64.ToType(), n)
		require.NoError(t, callOnce(f, x, x))
	}
	vals := x[0].Int64s(n)
	require.NotNil(t, vals)
	for i := 0; i < n; i++ {
		require.Equal(t, i%9 == 0, x[0].IsNull(i), "row %d", i)
		if i%9 != 0 {
			require.Equal(t, int64(i+4), vals[i], "row %d", i)
		}
	}
}

func TestBadInput(t *testing.T) {
	mustLoad(t)
	f, err := Lookup("test_copy", "C")
	require.NoError(t, err)
	mp := mpool.MustNewZero()
	src := buildVec(t, types.T_int64.ToType(), 5, func(i int) (any, bool) { return int64(i), false }, mp)
	defer src.Free(mp)

	in := make([]Vector, 1)
	out := make([]Vector, 1)
	defer FreeVecs(out)
	keep := in[0].SetInput(src)
	out[0].SetOutput(types.T_int64.ToType(), 6) // row count disagrees
	require.ErrorContains(t, callOnce(f, in, out), "malformed vector")
	out[0].SetOutput(types.T_int32.ToType(), 5)
	require.ErrorContains(t, callOnce(f, in, out), "unsupported argument type")
	require.ErrorContains(t, callOnce(f, in, nil), "wrong number of arguments")
	runtime.KeepAlive(keep)
}

// TestConfigureUDFs: a CN's [xcall] sets the C UDF settings; LoadAtStartup,
// which every service of a process calls, does not.
// The CNs of one process share the settings: one that differs is refused.
func TestConfigureUDFs(t *testing.T) {
	old := udfSettings.Swap(nil)
	defer udfSettings.Store(old)
	off := false
	cfg := Config{CUDF: &off, CLibDir: "/udf"}
	require.NoError(t, ConfigureUDFs(cfg))
	require.Equal(t, UDFSettings{LibDir: "/udf", JitCacheIdle: DefaultJitCacheIdle, JitCacheMaxUnits: DefaultJitCacheMaxUnits}, Settings())
	LoadAtStartup(Config{})
	require.False(t, Settings().Enabled)
	// A second CN with the same settings; one with the default c-udf = true
	// or another c-lib-dir is refused and changes nothing.
	require.NoError(t, ConfigureUDFs(cfg))
	require.ErrorContains(t, ConfigureUDFs(Config{CLibDir: "/udf"}), "must have the same [xcall]")
	require.ErrorContains(t, ConfigureUDFs(Config{CUDF: &off, CLibDir: "/other"}), "must have the same [xcall]")
	require.False(t, Settings().Enabled)
	require.Equal(t, "/udf", Settings().LibDir)

	require.NoError(t, CheckUDFSettings())
	require.NoError(t, CheckUDFSettings(cfg, Config{CUDF: &off, CLibDir: "/udf", JitCacheMaxUnits: DefaultJitCacheMaxUnits}))
	require.ErrorContains(t, CheckUDFSettings(cfg, Config{CLibDir: "/udf"}), "must have the same [xcall]")
}
