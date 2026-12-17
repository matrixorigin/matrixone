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

package plan

import (
	"bytes"
	"compress/gzip"
	"testing"

	"github.com/gogo/protobuf/proto"
	"github.com/gogo/protobuf/protoc-gen-gogo/descriptor"
	"github.com/stretchr/testify/require"
)

func TestColDefUniqueWireField(t *testing.T) {
	const fieldTag = 21
	const fieldWireTag = byte(0xa8)

	col := &ColDef{Unique: true}
	wire, err := proto.Marshal(col)
	require.NoError(t, err)
	require.True(t, bytes.Contains(wire, []byte{fieldWireTag, 0x01, 0x01}))

	var decoded ColDef
	require.NoError(t, proto.Unmarshal(wire, &decoded))
	require.True(t, decoded.GetUnique())

	combined := &ColDef{
		Name:         "uk",
		OriginName:   "UK",
		GeneratedCol: &GeneratedCol{IsStored: true},
		Unique:       true,
	}
	combinedWire, err := proto.Marshal(combined)
	require.NoError(t, err)
	require.Equal(t, combined.ProtoSize(), len(combinedWire))
	var combinedDecoded ColDef
	require.NoError(t, proto.Unmarshal(combinedWire, &combinedDecoded))
	require.Equal(t, "UK", combinedDecoded.GetOriginName())
	require.NotNil(t, combinedDecoded.GetGeneratedCol())
	require.True(t, combinedDecoded.GetGeneratedCol().GetIsStored())
	require.True(t, combinedDecoded.GetUnique())

	rawDescriptor, _ := (&ColDef{}).Descriptor()
	reader, err := gzip.NewReader(bytes.NewReader(rawDescriptor))
	require.NoError(t, err)
	defer reader.Close()
	descriptorBytes := new(bytes.Buffer)
	_, err = descriptorBytes.ReadFrom(reader)
	require.NoError(t, err)

	file := new(descriptor.FileDescriptorProto)
	require.NoError(t, proto.Unmarshal(descriptorBytes.Bytes(), file))
	for _, message := range file.GetMessageType() {
		if message.GetName() != "ColDef" {
			continue
		}
		for _, field := range message.GetField() {
			if field.GetName() == "unique" {
				require.Equal(t, int32(fieldTag), field.GetNumber())
				return
			}
		}
		t.Fatal("ColDef descriptor has no unique field")
	}
	t.Fatal("plan descriptor has no ColDef message")
}
