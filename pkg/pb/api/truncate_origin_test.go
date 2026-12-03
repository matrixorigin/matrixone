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

	"github.com/stretchr/testify/require"
)

func TestSchemaExtraTruncateOriginWire(t *testing.T) {
	// main's 19–22 carry unrelated table properties. They must survive a
	// decode/encode round trip and must not establish a truncate origin.
	mainProperties := []byte{0x98, 1, 3, 0xa0, 1, 4, 0xa8, 1, 5, 0xb0, 1, 6}
	legacy := MustUnmarshalTblExtra(mainProperties)
	id, version := legacy.TableTruncateOrigin(3, 102, 0)
	require.Equal(t, uint64(102), id)
	require.Zero(t, version)
	require.Equal(t, mainProperties, MustMarshalTblExtra(legacy))

	extra := &SchemaExtra{TruncateOriginTableId: 17, TruncateOriginSchemaVersion: 3, TruncateOriginLogicalId: 9}
	wire := MustMarshalTblExtra(extra)
	require.Equal(t, []byte{0xc0, 0x0c, 17, 0xc8, 0x0c, 3, 0xd0, 0x0c, 9}, wire)
	extra = CloneExtra(MustUnmarshalTblExtra(wire))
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
