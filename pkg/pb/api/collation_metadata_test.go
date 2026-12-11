// Copyright 2026 Matrix Origin
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at http://www.apache.org/licenses/LICENSE-2.0
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package api

import (
	"testing"

	"github.com/gogo/protobuf/proto"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/stretchr/testify/require"
)

func TestSchemaExtraCollationRoundTrip(t *testing.T) {
	for _, extra := range []*SchemaExtra{{}, {DefaultCharset: 3},
		{DefaultCharset: 4, CollationVersion: 1, KeyFormat: 1, AutoIdCache: 7, XXX_unrecognized: []byte{0x98, 0x06, 0x07}}} {
		wire, err := extra.Marshal()
		require.NoError(t, err)
		var restored SchemaExtra
		require.NoError(t, restored.Unmarshal(wire))
		require.True(t, proto.Equal(extra, &restored))
		require.True(t, proto.Equal(extra, CloneExtra(&restored)))
	}
	for _, extra := range []*SchemaExtra{{DefaultCharset: 259}, {CollationVersion: 2}, {KeyFormat: 2}} {
		wire, err := extra.Marshal()
		require.NoError(t, err)
		var restored SchemaExtra
		require.Error(t, restored.Unmarshal(wire))
	}
}

func TestEnumTableDefaultRoundTrip(t *testing.T) {
	original := &SchemaExtra{EnumUnsupportedDefault: &plan.EnumUnsupportedDefault{Charset: "latin1"}}
	wire, err := original.Marshal()
	require.NoError(t, err)
	require.Equal(t, append([]byte{0xba, 0x01, 0x08, 0x0a, 0x06}, []byte("latin1")...), wire)
	var decoded SchemaExtra
	require.NoError(t, decoded.Unmarshal(wire))
	require.True(t, proto.Equal(original, &decoded))
	copy := CloneExtra(&decoded)
	copy.EnumUnsupportedDefault.Charset = "changed"
	require.Equal(t, "latin1", decoded.EnumUnsupportedDefault.Charset)
	for _, bad := range []*SchemaExtra{
		{DefaultCharset: 3, EnumUnsupportedDefault: &plan.EnumUnsupportedDefault{Charset: "latin1"}},
		{EnumUnsupportedDefault: &plan.EnumUnsupportedDefault{}},
	} {
		require.Error(t, bad.ValidateCollation())
	}
}

func TestSchemaExtraEnumDefaultAndCopyColumnOrigins(t *testing.T) {
	enumOnly := &SchemaExtra{EnumUnsupportedDefault: &plan.EnumUnsupportedDefault{Charset: "latin1"}}
	copyOnly := &SchemaExtra{CopyColumnOrigins: &CopyColumnOrigins{
		PhysicalId: 55,
		Columns:    []*CopyColumnOrigin{{Sequence: 3, OriginalPhysicalId: 27, OriginalSequence: 2}},
	}}
	enumWire, err := enumOnly.Marshal()
	require.NoError(t, err)
	copyWire, err := copyOnly.Marshal()
	require.NoError(t, err)
	require.GreaterOrEqual(t, len(copyWire), 2)
	require.Equal(t, []byte{0xc2, 0x01}, copyWire[:2])

	wire := append(enumWire, copyWire...)
	var decoded SchemaExtra
	require.NoError(t, decoded.Unmarshal(wire))
	require.True(t, proto.Equal(enumOnly.EnumUnsupportedDefault, decoded.EnumUnsupportedDefault))
	require.Equal(t, CopyColumnIdentity{PhysicalID: 27, Sequence: 2}, ResolveCopyColumnIdentity(&decoded, 55, 3))

	clone := CloneExtra(&decoded)
	clonedWire, err := clone.Marshal()
	require.NoError(t, err)
	require.Equal(t, wire, clonedWire)
	clone.EnumUnsupportedDefault.Charset = "changed"
	clone.CopyColumnOrigins.Columns[0].OriginalPhysicalId = 1
	require.Equal(t, "latin1", decoded.EnumUnsupportedDefault.Charset)
	require.Equal(t, CopyColumnIdentity{PhysicalID: 27, Sequence: 2}, ResolveCopyColumnIdentity(&decoded, 55, 3))
}
