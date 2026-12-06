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

package catalog

import (
	"testing"

	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/objectio"
	"github.com/matrixorigin/matrixone/pkg/objectio/ioutil"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/iface/data"
	"github.com/stretchr/testify/require"
)

type replayCNDataFactory struct{}

func (*replayCNDataFactory) MakeTableFactory() TableDataFactory {
	return func(*TableEntry) data.Table { return nil }
}

func (*replayCNDataFactory) MakeObjectFactory() ObjectDataFactory {
	return func(*ObjectEntry) data.Object { return &replayCNObject{} }
}

type replayCNObject struct{ data.Object }

func (*replayCNObject) UpdateMeta(any)    {}
func (*replayCNObject) TryUpgrade() error { return nil }

func TestReplayObjectDropRestoresCNDeletedProvenance(t *testing.T) {
	c := MockCatalog(&replayCNDataFactory{})
	defer c.Close()
	db, err := c.CreateDBEntry("db", "", "", nil)
	require.NoError(t, err)
	table, err := db.CreateTableEntry(MockSchema(1, 0), nil, nil)
	require.NoError(t, err)

	objectID := objectio.NewObjectid()
	createStats := objectio.NewObjectStatsWithObjectID(&objectID, false, false, true)
	createTS := types.BuildTS(1, 0)
	c.OnReplayObjectBatch_V2(
		db.ID, table.ID, ioutil.ObjectType_Tombstone, *createStats, createTS, types.TS{},
	)

	// A later checkpoint replays the drop after the create already exists. Its
	// stats carry the CN publication provenance and must not be discarded.
	dropStats := createStats.Clone()
	objectio.SetObjectStatsCNDeleted(dropStats, true)
	c.OnReplayObjectBatch_V2(
		db.ID, table.ID, ioutil.ObjectType_Tombstone, *dropStats, createTS, types.BuildTS(2, 0),
	)

	it := table.MakeTombstoneObjectIt()
	defer it.Release()
	found := false
	for ok := it.Last(); ok; ok = it.Prev() {
		entry := it.Item()
		if entry.IsDEntry() && *entry.ID() == objectID {
			found = true
			require.True(t, entry.HasDropCommitted())
			require.True(t, entry.ObjectStats.GetCNDeleted())
		}
	}
	require.True(t, found)
}
