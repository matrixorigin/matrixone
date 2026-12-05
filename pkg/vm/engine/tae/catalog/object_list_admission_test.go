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

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/objectio"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/iface/txnif"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/txn/txnbase"
	"github.com/stretchr/testify/require"
)

func TestObjectAdmissionPreservesCurrentOwner(t *testing.T) {
	factory := &replayCNDataFactory{}
	c := MockCatalog(factory)
	defer c.Close()
	db, err := c.CreateDBEntry("db", "", "", nil)
	require.NoError(t, err)
	table, err := db.CreateTableEntry(MockSchema(1, 0), nil, nil)
	require.NoError(t, err)
	id := objectio.NewObjectid()
	stats := objectio.NewObjectStatsWithObjectID(&id, false, false, false)
	original, err := table.CreateCommittedObject(types.BuildTS(1, 0), &objectio.CreateObjOpt{Stats: stats}, factory.MakeObjectFactory())
	require.NoError(t, err)

	// Both callers observed the same source before either published a drop.
	list := table.getObjectList(false)
	first, isNew, err := list.dropObjectIfCurrent(original, txnbase.MockTxnReaderWithNow(), false)
	require.NoError(t, err)
	require.True(t, isNew)
	_, _, err = list.dropObjectIfCurrent(original, txnbase.MockTxnReaderWithNow(), false)
	require.ErrorIs(t, err, txnif.ErrTxnWWConflict)
	require.Same(t, first, list.GetLastestNode(&id))

	// A second live create with the same output ID must not replace the first.
	outputID := objectio.NewObjectid()
	output := objectio.NewObjectStatsWithObjectID(&outputID, false, false, false)
	owner, err := table.CreateObject(txnbase.MockTxnReaderWithNow(), &objectio.CreateObjOpt{Stats: output}, factory.MakeObjectFactory())
	require.NoError(t, err)
	_, err = table.CreateObject(txnbase.MockTxnReaderWithNow(), &objectio.CreateObjOpt{Stats: output}, factory.MakeObjectFactory())
	require.True(t, moerr.IsMoErrCode(err, moerr.OkExpectedDup), "%v", err)
	require.Same(t, owner, list.GetLastestNode(&outputID))
}
