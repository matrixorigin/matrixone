// Copyright 2026 Matrix Origin
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at http://www.apache.org/licenses/LICENSE-2.0
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package containers

import (
	"bytes"
	"io"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/common"
	"github.com/stretchr/testify/require"
)

func TestCollationMetadataBatchReadersRejectBeforeAllocation(t *testing.T) {
	typ := types.NewWithCharset(types.T_varchar, 8, 0, 3)
	typ.CollationVersion = 2
	for _, variant := range []string{"current", "v1", "v2"} {
		t.Run(variant, func(t *testing.T) {
			envelope := MakeVector(types.T_varchar.ToType(), common.DefaultAllocator)
			defer ReleaseVector(envelope)
			envelope.MustAppendValue(types.EncodeFixed(uint16(1)), false)
			envelope.MustAppendValue([]byte("v"), false)
			envelope.MustAppendValue(types.EncodeType(&typ), false)
			var wire bytes.Buffer
			var err error
			if variant == "current" {
				_, err = writeVector(envelope, &wire)
			} else {
				_, err = writeVectorV1(envelope, &wire)
			}
			require.NoError(t, err)
			bat := batch.NewBatchWithAttr(0)
			defer bat.Close()
			var read func(*batch.BatchWithAttr, io.Reader) (int64, error)
			switch variant {
			case "current":
				read = ReadBatch
			case "v1":
				read = ReadBatchV1
			case "v2":
				read = ReadBatchV2
			}
			require.NotPanics(t, func() { _, err = read(bat, bytes.NewReader(wire.Bytes())) })
			require.ErrorContains(t, err, "collation")
			require.Empty(t, bat.Vecs)
			require.Empty(t, bat.Attrs)
		})
	}
}

func TestCollationMetadataBatchPayloadRejection(t *testing.T) {
	for _, variant := range []string{"current", "v1", "v2"} {
		t.Run(variant, func(t *testing.T) {
			typ := types.NewWithCharset(types.T_varchar, 8, 0, 3)
			envelope := MakeVector(types.T_varchar.ToType(), common.DefaultAllocator)
			defer ReleaseVector(envelope)
			envelope.MustAppendValue(types.EncodeFixed(uint16(1)), false)
			envelope.MustAppendValue([]byte("v"), false)
			envelope.MustAppendValue(types.EncodeType(&typ), false)
			data := MakeVector(typ, common.DefaultAllocator)
			defer ReleaseVector(data)
			data.MustAppendValue([]byte("x"), false)
			var wire, payload bytes.Buffer
			var err error
			if variant == "current" {
				_, err = writeVector(envelope, &wire)
				require.NoError(t, err)
				_, err = writeVector(data, &payload)
			} else {
				_, err = writeVectorV1(envelope, &wire)
				require.NoError(t, err)
				_, err = writeVectorV1(data, &payload)
			}
			require.NoError(t, err)
			// TN length prefix, vector class, then byte 3 of the native Type.
			payload.Bytes()[8+1+3] = 2
			_, err = wire.Write(payload.Bytes())
			require.NoError(t, err)
			bat := batch.NewBatchWithAttr(0)
			defer bat.Close()
			read := ReadBatch
			if variant == "v1" {
				read = ReadBatchV1
			} else if variant == "v2" {
				read = ReadBatchV2
			}
			_, err = read(bat, bytes.NewReader(wire.Bytes()))
			require.ErrorContains(t, err, "collation")
			require.Empty(t, bat.Vecs, "failed vector must not transfer into the batch")
		})
	}
}

func TestCollationMetadataBatchEnvelopeShape(t *testing.T) {
	for _, rows := range [][][]byte{
		{}, {{1}}, {types.EncodeFixed(uint16(1))},
		{types.EncodeFixed(uint16(1)), nil, make([]byte, types.TSize)},
		{types.EncodeFixed(uint16(1)), []byte("v"), nil},
		{types.EncodeFixed(uint16(1)), []byte("v"), {1}},
	} {
		envelope := MakeVector(types.T_varchar.ToType(), common.DefaultAllocator)
		for _, row := range rows {
			envelope.MustAppendValue(row, row == nil)
		}
		require.Error(t, validateBatchTypeMetadata(envelope))
		ReleaseVector(envelope)
	}
	envelope := MakeVector(types.T_varchar.ToType(), common.DefaultAllocator)
	defer ReleaseVector(envelope)
	envelope.MustAppendValue(types.EncodeFixed(uint16(0)), false)
	require.NoError(t, validateBatchTypeMetadata(envelope))
}
