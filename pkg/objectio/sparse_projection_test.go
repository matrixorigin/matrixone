// Copyright 2026 Matrix Origin
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package objectio

import (
	"bytes"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/compress"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/stretchr/testify/require"
)

func TestSparseDataProjectionPhysicalEvidence(t *testing.T) {
	const mb = 1 << 20
	id := NewObjectid()
	name := BuildObjectNameWithObjectID(&id)
	loc := BuildLocation(name, NewExtent(compress.None, 32*mb, 1000, 1000), 2000, 0)
	header := IOEntryHeader{Type: IOET_ObjMeta, Version: IOET_ObjectMeta_V3}
	prefix := buildObjectMetaV3()
	prefix.SetDataMetaCount(1)
	prefix.SetDataMetaOffset(prefix.HeaderLength())

	for _, tt := range []struct {
		name    string
		project uint32
		skipped uint32
		mutate  func(ObjectMeta, ObjectDataMeta, BlockObject, Location)
		want    bool
	}{
		{name: "one dominant compressed extent", project: mb, skipped: 9 * mb, want: true},
		{name: "exact large-span threshold", project: mb, skipped: 8 * mb},
		{name: "exact relative threshold", project: 2 * mb, skipped: 14 * mb},
		{name: "separate gaps do not add", project: mb, skipped: 6 * mb},
		{name: "wide schema with small vector extent", project: mb, skipped: 32 << 10},
		{name: "no projected data", skipped: 9 * mb},
		{name: "all vector rows null", project: mb, skipped: 9 * mb, mutate: func(_ ObjectMeta, data ObjectDataMeta, _ BlockObject, _ Location) {
			data.MustGetColumn(1).SetNullCnt(data.BlockHeader().Rows())
		}},
		{name: "old format", project: mb, skipped: 9 * mb, mutate: func(meta ObjectMeta, _ ObjectDataMeta, _ BlockObject, _ Location) {
			old := IOEntryHeader{Type: IOET_ObjMeta, Version: IOET_ObjectMeta_V2}
			copy(meta, EncodeIOEntryHeader(&old))
		}},
		{name: "invalid data offset", project: mb, skipped: 9 * mb, mutate: func(meta ObjectMeta, _ ObjectDataMeta, _ BlockObject, _ Location) {
			objectMetaV3(meta[IOEntryHeaderSize:]).SetDataMetaOffset(^uint32(0))
		}},
		{name: "index count mismatch", project: mb, skipped: 9 * mb, mutate: func(_ ObjectMeta, data ObjectDataMeta, _ BlockObject, _ Location) {
			data.BlockIndex().SetBlockCount(2)
		}},
		{name: "block overlaps index", project: mb, skipped: 9 * mb, mutate: func(_ ObjectMeta, data ObjectDataMeta, b BlockObject, _ Location) {
			data.BlockIndex().SetBlockMetaPos(0, data.Length(), uint32(len(b)))
		}},
		{name: "block length overflow", project: mb, skipped: 9 * mb, mutate: func(_ ObjectMeta, data ObjectDataMeta, _ BlockObject, _ Location) {
			pos, _ := data.BlockIndex().BlockMetaPos(0)
			data.BlockIndex().SetBlockMetaPos(0, pos, ^uint32(0))
		}},
		{name: "different block sequence", project: mb, skipped: 9 * mb, mutate: func(_ ObjectMeta, _ ObjectDataMeta, b BlockObject, _ Location) {
			b.BlockHeader().SetSequence(1)
		}},
		{name: "different object", project: mb, skipped: 9 * mb, mutate: func(_ ObjectMeta, _ ObjectDataMeta, _ BlockObject, loc Location) {
			loc[0] ^= 1
		}},
		{name: "missing filter column", project: mb, skipped: 9 * mb, mutate: func(_ ObjectMeta, _ ObjectDataMeta, b BlockObject, _ Location) {
			b.ColumnMeta(0).setDataType(uint8(types.T_any))
		}},
		{name: "different stored vector type", project: mb, skipped: 9 * mb, mutate: func(_ ObjectMeta, _ ObjectDataMeta, b BlockObject, _ Location) {
			b.ColumnMeta(1).setDataType(uint8(types.T_array_float64))
		}},
		{name: "implicit commit timestamp", project: mb, skipped: 9 * mb, mutate: func(_ ObjectMeta, _ ObjectDataMeta, b BlockObject, _ Location) {
			b.BlockHeader().SetMaxSeqnum(1)
		}},
		{name: "block outside data metadata", project: mb, skipped: 9 * mb, mutate: func(_ ObjectMeta, _ ObjectDataMeta, _ BlockObject, loc Location) {
			loc.SetID(1)
		}},
		{name: "extent disagrees with block metadata", project: mb, skipped: 9 * mb, mutate: func(_ ObjectMeta, _ ObjectDataMeta, b BlockObject, _ Location) {
			b.ColumnMeta(1).Location().SetOffset(31 * mb)
		}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			data := BuildMetaData(1, 3)
			segment := loc.Name().SegmentId()
			data.BlockHeader().SetBlockID(NewBlockid(&segment, loc.Name().Num(), 1))
			data.BlockHeader().SetMaxSeqnum(2)
			data.BlockHeader().SetRows(2000)
			block := data.GetBlockMeta(0)
			offset := uint32(HeaderSize)
			for i, size := range []uint32{tt.project, tt.skipped, 6 * mb} {
				seq := uint16(i)
				typ := types.T_array_float32
				if i == 0 {
					typ = types.T_varchar
				}
				loc := NewExtent(compress.None, offset, size, size)
				data.MustGetColumn(seq).setLocation(loc)
				block.ColumnMeta(seq).setLocation(loc)
				block.ColumnMeta(seq).setDataType(uint8(typ))
				offset += size
			}

			meta := ObjectMeta(bytes.Join([][]byte{EncodeIOEntryHeader(&header), prefix, data}, nil))
			loc := Location(bytes.Clone(loc))
			if tt.mutate != nil {
				d := meta.MustDataMeta()
				tt.mutate(meta, d, d.GetBlockMeta(0), loc)
			}
			projection := SparseDataProjection{
				ReadColumns:    map[uint16]types.T{0: types.T_varchar},
				OmittedVectors: map[uint16]types.T{1: types.T_array_float32, 2: types.T_array_float32},
			}
			require.Equal(t, tt.want, projection.IsSparse(meta, loc))
		})
	}
}
