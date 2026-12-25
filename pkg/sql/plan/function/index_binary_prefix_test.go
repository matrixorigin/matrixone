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

package function

import (
	"context"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/stretchr/testify/require"
)

func TestIndexBinaryPrefixOverloadsAndByteSemantics(t *testing.T) {
	ctx := context.Background()
	proc := testutil.NewProcess(t)

	t.Run("overload resolution and return types", func(t *testing.T) {
		cases := []struct {
			name      string
			inputType types.Type
			wantOid   types.T
			wantWidth int32
		}{
			{
				name:      "varbinary preserves width",
				inputType: types.New(types.T_varbinary, 40, 0),
				wantOid:   types.T_varbinary,
				wantWidth: 40,
			},
			{
				name:      "binary maps to varbinary",
				inputType: types.New(types.T_binary, 10, 0),
				wantOid:   types.T_varbinary,
				wantWidth: types.MaxVarBinaryLen,
			},
			{
				name:      "blob maps to varbinary",
				inputType: types.T_blob.ToType(),
				wantOid:   types.T_varbinary,
				wantWidth: types.MaxVarBinaryLen,
			},
		}

		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				res, err := GetFunctionByName(ctx, "_index_binary_prefix", []types.Type{
					tc.inputType,
					types.T_int64.ToType(),
				})
				require.NoError(t, err)
				_, needCast := res.ShouldDoImplicitTypeCast()
				require.False(t, needCast)
				ret := res.GetReturnType()
				require.Equal(t, tc.wantOid, ret.Oid)
				require.Equal(t, tc.wantWidth, ret.Width)

				ov, err := GetFunctionById(ctx, res.GetEncodedOverloadID())
				require.NoError(t, err)
				fn, _, _, _ := ov.GetExecuteMethod()
				require.NotNil(t, fn)

				inBytes := vector.NewVec(tc.inputType)
				defer inBytes.Free(proc.Mp())
				require.NoError(t, vector.AppendBytes(inBytes, []byte{0xFF, 0xFE, 0x80, 0x01, 0xAA}, false, proc.Mp()))
				require.NoError(t, vector.AppendBytes(inBytes, []byte{0xFE, 0xFF, 0x81, 0x01, 0xBB}, false, proc.Mp()))
				require.NoError(t, vector.AppendBytes(inBytes, []byte{0xC3, 0xA9, 0x01, 0x02, 0xAA}, false, proc.Mp()))
				require.NoError(t, vector.AppendBytes(inBytes, []byte{0x00, 0x01, 0x00, 0x02, 0x03}, false, proc.Mp()))
				require.NoError(t, vector.AppendBytes(inBytes, []byte{0x01, 0x02}, false, proc.Mp()))
				require.NoError(t, vector.AppendBytes(inBytes, []byte{0x01, 0x02, 0x03, 0x04}, false, proc.Mp()))
				require.NoError(t, vector.AppendBytes(inBytes, []byte{0xAA, 0xBB}, false, proc.Mp()))
				require.NoError(t, vector.AppendBytes(inBytes, []byte{0xCC, 0xDD}, false, proc.Mp()))
				require.NoError(t, vector.AppendBytes(inBytes, nil, true, proc.Mp()))
				require.NoError(t, vector.AppendBytes(inBytes, []byte{0x01, 0x02, 0x03, 0x04, 0x05}, false, proc.Mp()))

				inLens := vector.NewVec(types.T_int64.ToType())
				defer inLens.Free(proc.Mp())
				for _, item := range []struct {
					v    int64
					null bool
				}{
					{4, false},
					{4, false},
					{4, false},
					{4, false},
					{4, false},
					{4, false},
					{0, false},
					{-3, false},
					{4, false},
					{0, true},
				} {
					require.NoError(t, vector.AppendFixed(inLens, item.v, item.null, proc.Mp()))
				}

				out := vector.NewFunctionResultWrapper(ret, proc.Mp())
				defer out.Free()
				require.NoError(t, out.PreExtendAndReset(10))
				require.NoError(t, fn([]*vector.Vector{inBytes, inLens}, out, proc, 10, nil))

				outVec := out.GetResultVector()
				want := []struct {
					b    []byte
					null bool
				}{
					{[]byte{0xFF, 0xFE, 0x80, 0x01}, false},
					{[]byte{0xFE, 0xFF, 0x81, 0x01}, false},
					{[]byte{0xC3, 0xA9, 0x01, 0x02}, false},
					{[]byte{0x00, 0x01, 0x00, 0x02}, false},
					{[]byte{0x01, 0x02}, false},
					{[]byte{0x01, 0x02, 0x03, 0x04}, false},
					{[]byte{}, false},
					{[]byte{}, false},
					{nil, true},
					{nil, true},
				}
				for i, w := range want {
					require.Equal(t, w.null, outVec.IsNull(uint64(i)), "row %d null mismatch", i)
					if !w.null {
						require.Equal(t, w.b, outVec.GetBytesAt(i), "row %d bytes mismatch", i)
					}
				}
			})
		}
	})

	t.Run("select list skips masked rows", func(t *testing.T) {
		res, err := GetFunctionByName(ctx, "_index_binary_prefix", []types.Type{
			types.New(types.T_varbinary, 40, 0),
			types.T_int64.ToType(),
		})
		require.NoError(t, err)
		ov, err := GetFunctionById(ctx, res.GetEncodedOverloadID())
		require.NoError(t, err)
		fn, _, _, _ := ov.GetExecuteMethod()

		inBytes := vector.NewVec(types.New(types.T_varbinary, 40, 0))
		defer inBytes.Free(proc.Mp())
		require.NoError(t, vector.AppendBytes(inBytes, []byte{0x01, 0x02, 0x03, 0x04, 0x05}, false, proc.Mp()))
		require.NoError(t, vector.AppendBytes(inBytes, []byte{0xFF, 0xFE, 0xFD, 0xFC, 0xFB}, false, proc.Mp()))
		require.NoError(t, vector.AppendBytes(inBytes, []byte{0x10, 0x20, 0x30, 0x40, 0x50}, false, proc.Mp()))

		inLens, err := vector.NewConstFixed(types.T_int64.ToType(), int64(4), 3, proc.Mp())
		require.NoError(t, err)
		defer inLens.Free(proc.Mp())

		out := vector.NewFunctionResultWrapper(res.GetReturnType(), proc.Mp())
		defer out.Free()
		require.NoError(t, out.PreExtendAndReset(3))
		sel := &FunctionSelectList{AnyNull: true, SelectList: []bool{true, false, true}}
		require.NoError(t, fn([]*vector.Vector{inBytes, inLens}, out, proc, 3, sel))

		outVec := out.GetResultVector()
		require.False(t, outVec.IsNull(0))
		require.Equal(t, []byte{0x01, 0x02, 0x03, 0x04}, outVec.GetBytesAt(0))
		require.True(t, outVec.IsNull(1))
		require.False(t, outVec.IsNull(2))
		require.Equal(t, []byte{0x10, 0x20, 0x30, 0x40}, outVec.GetBytesAt(2))
	})

	t.Run("append bytes allocation failure propagates error", func(t *testing.T) {
		res, err := GetFunctionByName(ctx, "_index_binary_prefix", []types.Type{
			types.T_blob.ToType(),
			types.T_int64.ToType(),
		})
		require.NoError(t, err)
		ov, err := GetFunctionById(ctx, res.GetEncodedOverloadID())
		require.NoError(t, err)
		fn, _, _, _ := ov.GetExecuteMethod()

		const rows = 20
		inBytes := vector.NewVec(types.T_blob.ToType())
		defer inBytes.Free(proc.Mp())
		payload := make([]byte, types.MaxVarBinaryLen)
		for i := range payload {
			payload[i] = byte(i + 1)
		}
		for range rows {
			require.NoError(t, vector.AppendBytes(inBytes, payload, false, proc.Mp()))
		}

		inLens, err := vector.NewConstFixed(types.T_int64.ToType(), int64(types.MaxVarBinaryLen), rows, proc.Mp())
		require.NoError(t, err)
		defer inLens.Free(proc.Mp())

		smallMP, err := mpool.NewMPool("tiny_prefix_cap", mpool.MB, mpool.NoFixed)
		require.NoError(t, err)
		defer mpool.DeleteMPool(smallMP)

		out := vector.NewFunctionResultWrapper(res.GetReturnType(), smallMP)
		defer out.Free()
		require.NoError(t, out.PreExtendAndReset(rows))
		err = fn([]*vector.Vector{inBytes, inLens}, out, proc, rows, nil)
		require.Error(t, err)
	})

	t.Run("blob_and_varbinary_prefix_width_boundary", func(t *testing.T) {
		res, err := GetFunctionByName(ctx, "_index_binary_prefix", []types.Type{
			types.T_blob.ToType(),
			types.T_int64.ToType(),
		})
		require.NoError(t, err)
		ov, err := GetFunctionById(ctx, res.GetEncodedOverloadID())
		require.NoError(t, err)
		fn, _, _, _ := ov.GetExecuteMethod()

		blobPayload := make([]byte, types.MaxVarBinaryLen+4096)
		for i := range blobPayload {
			blobPayload[i] = byte(0x80 + (i % 127))
		}
		inBlob := vector.NewVec(types.T_blob.ToType())
		defer inBlob.Free(proc.Mp())
		require.NoError(t, vector.AppendBytes(inBlob, blobPayload, false, proc.Mp()))

		// Exact MaxVarBinaryLen (65535) succeeds and returns exact leading raw bytes.
		lenMax, err := vector.NewConstFixed(types.T_int64.ToType(), int64(types.MaxVarBinaryLen), 1, proc.Mp())
		require.NoError(t, err)
		defer lenMax.Free(proc.Mp())
		outOK := vector.NewFunctionResultWrapper(res.GetReturnType(), proc.Mp())
		defer outOK.Free()
		require.NoError(t, outOK.PreExtendAndReset(1))
		require.NoError(t, fn([]*vector.Vector{inBlob, lenMax}, outOK, proc, 1, nil))
		require.Equal(t, blobPayload[:types.MaxVarBinaryLen], outOK.GetResultVector().GetBytesAt(0))

		// MaxVarBinaryLen+1 (65536) MUST fail closed instead of producing an over-width VARBINARY payload.
		lenOver, err := vector.NewConstFixed(types.T_int64.ToType(), int64(types.MaxVarBinaryLen+1), 1, proc.Mp())
		require.NoError(t, err)
		defer lenOver.Free(proc.Mp())
		outOver := vector.NewFunctionResultWrapper(res.GetReturnType(), proc.Mp())
		defer outOver.Free()
		require.NoError(t, outOver.PreExtendAndReset(1))
		err = fn([]*vector.Vector{inBlob, lenOver}, outOver, proc, 1, nil)
		require.Error(t, err)
		require.Contains(t, err.Error(), "exceeds varbinary width")

		// Narrower declared VARBINARY width (40) also fails closed when result exceeds 40 bytes (including nil proc).
		resVB, err := GetFunctionByName(ctx, "_index_binary_prefix", []types.Type{
			types.New(types.T_varbinary, 40, 0),
			types.T_int64.ToType(),
		})
		require.NoError(t, err)
		ovVB, err := GetFunctionById(ctx, resVB.GetEncodedOverloadID())
		require.NoError(t, err)
		fnVB, _, _, _ := ovVB.GetExecuteMethod()

		inVB := vector.NewVec(types.New(types.T_varbinary, 40, 0))
		defer inVB.Free(proc.Mp())
		require.NoError(t, vector.AppendBytes(inVB, make([]byte, 50), false, proc.Mp()))
		len45, err := vector.NewConstFixed(types.T_int64.ToType(), int64(45), 1, proc.Mp())
		require.NoError(t, err)
		defer len45.Free(proc.Mp())
		outVB := vector.NewFunctionResultWrapper(resVB.GetReturnType(), proc.Mp())
		defer outVB.Free()
		require.NoError(t, outVB.PreExtendAndReset(1))
		err = fnVB([]*vector.Vector{inVB, len45}, outVB, nil, 1, nil)
		require.Error(t, err)
		require.Contains(t, err.Error(), "exceeds varbinary width")
	})

	t.Run("control_substring_unchanged_for_varchar_and_blob", func(t *testing.T) {
		varcharRes, err := GetFunctionByName(ctx, "substring", []types.Type{
			types.New(types.T_varchar, 40, 0),
			types.T_int64.ToType(),
			types.T_int64.ToType(),
		})
		require.NoError(t, err)
		require.Equal(t, types.T_varchar, varcharRes.GetReturnType().Oid)

		varbinaryRes, err := GetFunctionByName(ctx, "substring", []types.Type{
			types.New(types.T_varbinary, 40, 0),
			types.T_int64.ToType(),
			types.T_int64.ToType(),
		})
		require.NoError(t, err)
		require.Equal(t, types.T_blob, varbinaryRes.GetReturnType().Oid)

		tcc := NewFunctionTestCase(
			proc,
			[]FunctionTestInput{
				NewFunctionTestInput(types.T_blob.ToType(), []string{"中文"}, []bool{false}),
				NewFunctionTestInput(types.T_int64.ToType(), []int64{-3}, []bool{false}),
				NewFunctionTestInput(types.T_int64.ToType(), []int64{2}, []bool{false}),
			},
			NewFunctionTestResult(types.T_blob.ToType(), false, []string{""}, []bool{false}),
			SubStringWith3Args,
		)
		ok, info := tcc.Run()
		require.True(t, ok, info)
	})
}
