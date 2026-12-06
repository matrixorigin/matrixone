// Copyright 2021 - 2022 Matrix Origin
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//	http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.
package api

import (
	"testing"

	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/stretchr/testify/require"
)

func TestSchemaExtraCopyColumnOriginsWire(t *testing.T) {
	extra := &SchemaExtra{CopyColumnOrigins: &CopyColumnOrigins{
		PhysicalId: 20, Columns: []*CopyColumnOrigin{{Sequence: 2, OriginalPhysicalId: 10, OriginalSequence: 1, UnknownAncestor: true}},
	}}
	wire := MustMarshalTblExtra(extra)
	require.Equal(t, []byte{0xc2, 1, 12, 8, 20, 18, 8, 8, 2, 16, 10, 24, 1, 32, 1}, wire)
	decoded := MustUnmarshalTblExtra(wire)
	cloned := CloneExtra(decoded)
	require.Equal(t, extra.CopyColumnOrigins, cloned.CopyColumnOrigins)
	decoded.CopyColumnOrigins.Columns[0].OriginalSequence++
	require.Equal(t, CopyColumnIdentity{PhysicalID: 10, Sequence: 1, UnknownAncestor: true}, ResolveCopyColumnIdentity(cloned, 20, 10, 2))
	require.Equal(t, CopyColumnIdentity{PhysicalID: 20, Sequence: 3}, ResolveCopyColumnIdentity(cloned, 20, 10, 3))
	require.Equal(t, CopyColumnIdentity{PhysicalID: 21, Sequence: 2, UnknownAncestor: true}, ResolveCopyColumnIdentity(cloned, 21, 10, 2))
	require.Equal(t, CopyColumnIdentity{PhysicalID: 20, Sequence: 2, UnknownAncestor: true}, ResolveCopyColumnIdentity(nil, 20, 10, 2))
}

func TestSchemaExtraCopyColumnLegacyTruncateWire(t *testing.T) {
	extra := &SchemaExtra{CopyColumnOrigins: &CopyColumnOrigins{PhysicalId: 20, BirthAfter: 100, Columns: []*CopyColumnOrigin{
		{Sequence: 2, OriginalPhysicalId: 10, OriginalSequence: 1, UnknownAncestor: true,
			TruncateOriginTableId: 5, TruncateOriginSchemaVersion: 2, TruncateOriginColumn: "amount"},
		{Sequence: 3, OriginalPhysicalId: 11, OriginalSequence: 2, OriginalBirthAfter: 90},
	}}}
	decoded := MustUnmarshalTblExtra(MustMarshalTblExtra(CloneExtra(extra)))
	require.Equal(t, extra.CopyColumnOrigins, decoded.CopyColumnOrigins)
	require.Equal(t, TruncateColumnIdentity{PhysicalID: 5, SchemaVersion: 2, Name: "amount"}, ResolveCopyColumnIdentity(decoded, 20, 5, 2).TruncateOrigin)
	require.Zero(t, ResolveCopyColumnIdentity(decoded, 20, 5, 2).BirthAfter)
	require.Equal(t, int64(90), ResolveCopyColumnIdentity(decoded, 20, 5, 3).BirthAfter)
	require.Equal(t, int64(100), ResolveCopyColumnIdentity(decoded, 20, 5, 4).BirthAfter)
}

func TestSchemaExtraRestoreSourceLogicalIDWire(t *testing.T) {
	extra := &SchemaExtra{RestoreSourceLogicalId: 9}
	wire := MustMarshalTblExtra(extra)
	require.Equal(t, []byte{0xd8, 0x0c, 9}, wire)
	decoded := CloneExtra(MustUnmarshalTblExtra(wire))
	require.Equal(t, uint64(9), decoded.GetRestoreSourceLogicalId())
	id, version := decoded.TableTruncateOrigin(30, 40, 2)
	require.Equal(t, uint64(40), id)
	require.Equal(t, uint32(2), version)
}

func TestSchemaExtraTruncateOriginWire(t *testing.T) {
	// Tags 19–22 carry unrelated table properties. Tag 19 is also
	// DefaultCharset on 4.2; none of these tags establishes a truncate origin.
	mainProperties := []byte{0x98, 1, 3, 0xa0, 1, 4, 0xa8, 1, 5, 0xb0, 1, 6}
	legacy := MustUnmarshalTblExtra(mainProperties)
	require.Equal(t, uint32(3), legacy.DefaultCharset)
	id, version := legacy.TableTruncateOrigin(3, 102, 0)
	require.Equal(t, uint64(102), id)
	require.Zero(t, version)
	require.Equal(t, mainProperties, MustMarshalTblExtra(legacy))
	require.Zero(t, legacy.GetRestoreSourceLogicalId())

	extra := &SchemaExtra{TruncateOriginTableId: 17, TruncateOriginSchemaVersion: 3, TruncateOriginLogicalId: 9}
	wire := MustMarshalTblExtra(extra)
	require.Equal(t, []byte{0xc0, 0x0c, 17, 0xc8, 0x0c, 3, 0xd0, 0x0c, 9}, wire)

	extra.DefaultCharset = 3
	extra.EnumUnsupportedDefault = &plan.EnumUnsupportedDefault{Charset: "a", Collation: "b"}
	// Preserve the existing tags for new enum metadata alongside truncate lineage.
	wire = MustMarshalTblExtra(extra)
	require.Equal(t, []byte{
		0x98, 1, 3, // DefaultCharset, tag 19
		0xba, 1, 6, 0x0a, 1, 'a', 0x12, 1, 'b', // EnumUnsupportedDefault, tag 23
		0xc0, 0x0c, 17, 0xc8, 0x0c, 3, 0xd0, 0x0c, 9,
	}, wire)
	decoded := MustUnmarshalTblExtra(wire)
	extra = CloneExtra(decoded)
	require.Equal(t, uint32(3), extra.DefaultCharset)
	require.Equal(t, decoded.EnumUnsupportedDefault, extra.EnumUnsupportedDefault)
	decoded.EnumUnsupportedDefault.Charset = "changed"
	require.Equal(t, "a", extra.EnumUnsupportedDefault.GetCharset())
	for _, test := range []struct {
		name               string
		logicalID, tableID uint64
		schemaVersion      uint32
		wantID             uint64
		wantVersion        uint32
	}{
		{name: "consecutive truncate", logicalID: 9, tableID: 30, wantID: 17, wantVersion: 3},
		{name: "copy with new logical ID", logicalID: 11, tableID: 30, wantID: 30},
		{name: "schema updated", logicalID: 9, tableID: 30, schemaVersion: 1, wantID: 30, wantVersion: 1},
	} {
		t.Run(test.name, func(t *testing.T) {
			id, version := extra.TableTruncateOrigin(test.logicalID, test.tableID, test.schemaVersion)
			require.Equal(t, test.wantID, id)
			require.Equal(t, test.wantVersion, version)
		})
	}
}
