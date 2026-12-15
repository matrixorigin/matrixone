// Copyright 2021 - 2022 Matrix Origin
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
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"fmt"
	"math/rand"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
	"github.com/stretchr/testify/require"
)

// Digests generated independently using Go 1.26.4 compress/flate and
// klauspost/compress v1.18.7 level 6, each with the SQL length prefix.
func TestSQLCompressionFrames(t *testing.T) {
	random := make([]byte, 65535)
	_, _ = rand.New(rand.NewSource(33557)).Read(random)
	corpus := [][]byte{
		{},
		bytes.Repeat([]byte("A"), 40),
		{0, 0xff, 0x80, 0x27, 0, 0x9f},
		bytes.Repeat([]byte("matrixone payload\x00"), 2049),
		random,
		bytes.Repeat([]byte("Z"), 65535),
		nil,
	}
	for _, tc := range []struct {
		name   string
		encode executeLogicOfOverload
		hashes []string
	}{
		{"released COMPRESS", compressLegacy, []string{
			"b34548a3e796e3b9a4a17c8d2cc680206d8a79573edfbfa5510e7c7ae3fedca8",
			"aa7fc23ae6bd2c9a8a35056e4d0fd3929bf7c4a43b43037852244c486672af02",
			"06565a0646efcc471e67cb6acbc77d5e804fb6adefc25adc187625468d956942",
			"56cfa444cddf25cb5927c5758f6a6902148a964122a61fb035b108ca82e7b7cc",
			"b2cf27a2f98a9ae0e2e54cb22682641dc9ccdb0988686e9e5675b078c9fd3f4b",
			"661c20f0720b1422008e91b93e503437315ad2a88a1ec9b016ad07486e967475",
		}},
		{"COMPRESS_V2", CompressV2, []string{
			"45673cfcd9849e761a24b07d99f5c35167c343244c160b973b55a29408d9d988",
			"f858ea0111a0a3187984a58d1333174e8c2ce7a6daf80a125b4a0bb68ef8c7f2",
			"b2413c4aa5355528382ca99db8c5ea612cf1ac866ed8a1623aee512cc2c3eb7e",
			"e95475c4d8a70284666f2de7d8f34bde1c70613730d6d34115a33682ce822c9d",
			"65f81ec6b4bcd16118a9e0c1de97cff8ae119a3ab0e1ee8fed1827b4c16346c8",
			"ed1e0d18b47acbe27e7ee362aa64cad1495332fb04ad27f719f42463f4bb501f",
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			proc := testutil.NewProcessWithMPool(t, "", mpool.MustNewZero())
			t.Cleanup(proc.Free)
			input := vector.NewVec(types.T_blob.ToType())
			t.Cleanup(func() { input.Free(proc.Mp()) })
			for row, raw := range corpus {
				require.NoError(t, vector.AppendBytes(input, raw, row == len(corpus)-1, proc.Mp()))
			}
			encoded := compressionResult(t, proc, tc.encode, input)
			decoded := compressionResult(t, proc, UncompressV2, encoded)
			mysqlDecoded := compressionResult(t, proc, Uncompress, encoded)
			require.Equal(t, len(corpus), encoded.Length())
			require.Equal(t, len(corpus), decoded.Length())
			for row, hash := range tc.hashes {
				require.False(t, encoded.IsNull(uint64(row)), "row %d", row)
				require.Equal(t, hash, fmt.Sprintf("%x", sha256.Sum256(encoded.GetBytesAt(row))), "row %d", row)
				require.False(t, mysqlDecoded.IsNull(uint64(row)), "row %d", row)
				require.True(t, bytes.Equal(corpus[row], mysqlDecoded.GetBytesAt(row)), "row %d", row)
				require.False(t, decoded.IsNull(uint64(row)), "row %d", row)
				require.True(t, bytes.Equal(corpus[row], decoded.GetBytesAt(row)), "row %d", row)
			}
			require.True(t, encoded.IsNull(uint64(len(corpus)-1)))
			require.True(t, decoded.IsNull(uint64(len(corpus)-1)))
		})
	}
}

// Released COMPRESS(REPEAT('A', 40)).
const releasedRepeatAFrame = "\x28\x00\x00\x00\x72\x24\x12\x00\x02\x00\x00\xff\xff"

func TestUncompressV2RejectsMalformedFramesAndResets(t *testing.T) {
	proc := testutil.NewProcessWithMPool(t, "", mpool.MustNewZero())
	t.Cleanup(proc.Free)
	input := vector.NewVec(types.T_blob.ToType())
	t.Cleanup(func() { input.Free(proc.Mp()) })

	valid := []byte(releasedRepeatAFrame)
	withLength := func(length uint32) []byte {
		frame := bytes.Clone(valid)
		binary.LittleEndian.PutUint32(frame, length)
		return frame
	}
	for _, frame := range [][]byte{
		{},
		valid[:4],
		valid[:len(valid)-1],
		append(bytes.Clone(valid), 0),
		withLength(39),
		withLength(41),
		withLength(types.MaxBlobLen + 1),
		{1, 0, 0, 0, 0x07},
		valid,
	} {
		require.NoError(t, vector.AppendBytes(input, frame, false, proc.Mp()))
	}
	decoded := compressionResult(t, proc, UncompressV2, input)
	require.Equal(t, input.Length(), decoded.Length())
	for row := 0; row < input.Length()-1; row++ {
		require.True(t, decoded.IsNull(uint64(row)), "row %d", row)
	}
	last := decoded.Length() - 1
	require.False(t, decoded.IsNull(uint64(last)))
	require.Equal(t, bytes.Repeat([]byte("A"), 40), decoded.GetBytesAt(last))
}

func TestUncompressV2ConstantRows(t *testing.T) {
	const rows = 3
	proc := testutil.NewProcessWithMPool(t, "", mpool.MustNewZero())
	t.Cleanup(proc.Free)
	typ := types.T_blob.ToType()
	valid, err := vector.NewConstBytes(typ, []byte(releasedRepeatAFrame), rows, proc.Mp())
	require.NoError(t, err)
	t.Cleanup(func() { valid.Free(proc.Mp()) })
	invalid, err := vector.NewConstBytes(typ, []byte("bad"), rows, proc.Mp())
	require.NoError(t, err)
	t.Cleanup(func() { invalid.Free(proc.Mp()) })
	result := vector.NewFunctionResultWrapper(typ, proc.Mp())
	t.Cleanup(result.Free)

	for _, tc := range []struct {
		name  string
		input *vector.Vector
		mask  *FunctionSelectList
		nulls [rows]bool
	}{
		{"partially selected", valid, &FunctionSelectList{
			AnyNull: true, SelectList: []bool{true, false, true},
		}, [rows]bool{false, true, false}},
		{"malformed", invalid, nil, [rows]bool{true, true, true}},
		{"none selected", valid, &FunctionSelectList{AllNull: true}, [rows]bool{true, true, true}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			require.NoError(t, result.PreExtendAndReset(rows))
			require.NoError(t, UncompressV2([]*vector.Vector{tc.input}, result, proc, rows, tc.mask))
			out := result.GetResultVector()
			require.Equal(t, rows, out.Length())
			for row, isNull := range tc.nulls {
				require.Equal(t, isNull, out.IsNull(uint64(row)), "row %d", row)
				if !isNull {
					require.Equal(t, bytes.Repeat([]byte("A"), 40), out.GetBytesAt(row))
				}
			}
		})
	}
}

func compressionResult(t *testing.T, proc *process.Process, fn executeLogicOfOverload, input *vector.Vector) *vector.Vector {
	t.Helper()
	result := vector.NewFunctionResultWrapper(types.T_blob.ToType(), proc.Mp())
	t.Cleanup(result.Free)
	require.NoError(t, result.PreExtendAndReset(input.Length()))
	require.NoError(t, fn([]*vector.Vector{input}, result, proc, input.Length(), nil))
	return result.GetResultVector()
}

func TestSQLCompressionOverloadContract(t *testing.T) {
	standard := []types.T{types.T_varchar, types.T_char, types.T_text, types.T_blob}
	for _, function := range []struct {
		name string
		id   int32
		args []types.T
	}{
		{"compress", 387, standard},
		{"uncompress", 388, []types.T{types.T_blob, types.T_varchar, types.T_char, types.T_text}},
		{"compress_v2", 639, standard},
		{"uncompress_v2", 640, standard},
	} {
		offset := 0
		if function.id == COMPRESS || function.id == UNCOMPRESS {
			offset = 4
		}
		require.Len(t, allSupportedFunctions[function.id].Overloads, offset+4)
		for i, oid := range function.args {
			f, err := GetFunctionByName(t.Context(), function.name, []types.Type{oid.ToType()})
			require.NoError(t, err)
			id := encodeOverloadID(function.id, int32(i+offset))
			require.Equal(t, id, f.GetEncodedOverloadID())
			require.Equal(t, types.T_blob.ToType(), f.GetReturnType())
			registered, ok := GetFunctionByIdWithoutError(id)
			require.True(t, ok)
			require.Equal(t, []types.T{oid}, registered.args)
			require.Equal(t, types.T_blob, registered.retType(nil).Oid)
		}
	}
}

func TestReleasedCompressionOverloads(t *testing.T) {
	proc := testutil.NewProcess(t)
	t.Cleanup(proc.Free)
	input, err := vector.NewConstBytes(types.T_blob.ToType(), bytes.Repeat([]byte("A"), 40), 1, proc.Mp())
	require.NoError(t, err)
	t.Cleanup(func() { input.Free(proc.Mp()) })
	legacy, err := vector.NewConstBytes(types.T_blob.ToType(), []byte(releasedRepeatAFrame), 1, proc.Mp())
	require.NoError(t, err)
	t.Cleanup(func() { legacy.Free(proc.Mp()) })
	for i := int32(0); i < 4; i++ {
		encoder, ok := GetFunctionByIdWithoutError(encodeOverloadID(387, i))
		require.True(t, ok)
		encode, _, _, _ := encoder.GetExecuteMethod()
		encoded := compressionResult(t, proc, encode, input)
		require.Equal(t, []byte(releasedRepeatAFrame), encoded.GetBytesAt(0))
		fresh, ok := GetFunctionByIdWithoutError(encodeOverloadID(387, i+4))
		require.True(t, ok)
		require.Equal(t, encoder.args, fresh.args)
		writeZlib, _, _, _ := fresh.GetExecuteMethod()
		encoded = compressionResult(t, proc, writeZlib, input)
		require.Equal(t, []byte{40, 0, 0, 0, 0x78}, encoded.GetBytesAt(0)[:5])
		raw, err := mysqlUncompress(encoded.GetBytesAt(0), types.MaxBlobLen)
		require.NoError(t, err)
		require.Equal(t, input.GetBytesAt(0), raw)
		decoder, ok := GetFunctionByIdWithoutError(encodeOverloadID(388, i))
		require.True(t, ok)
		decode, _, _, _ := decoder.GetExecuteMethod()
		require.Equal(t, raw, compressionResult(t, proc, decode, legacy).GetBytesAt(0))
		require.True(t, compressionResult(t, proc, decode, encoded).IsNull(0))
		decoder, ok = GetFunctionByIdWithoutError(encodeOverloadID(388, i+4))
		require.True(t, ok)
		decode, _, _, _ = decoder.GetExecuteMethod()
		for _, frame := range []*vector.Vector{legacy, encoded} {
			require.Equal(t, raw, compressionResult(t, proc, decode, frame).GetBytesAt(0))
		}
	}
}
