// Copyright 2022 Matrix Origin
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

package disttae

import (
	"testing"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/stretchr/testify/require"
)

func TestWorkspaceSavepointMarkers(t *testing.T) {
	txn := &Transaction{}
	txn.CreateSavepoint("a")
	txn.CreateSavepoint("b")
	txn.CreateSavepoint("A")
	require.Len(t, txn.savepoints, 2)
	require.Equal(t, 1, txn.findSavepointLocked("a"))
	found, abort, err := txn.RollbackToSavepoint(t.Context(), "B")
	require.NoError(t, err)
	require.True(t, found)
	require.False(t, abort)
	require.False(t, txn.ReleaseSavepoint("a"))
	require.True(t, txn.ReleaseSavepoint("b"))
	found, abort, err = txn.RollbackToSavepoint(t.Context(), "b")
	require.NoError(t, err)
	require.False(t, found)
	require.False(t, abort)
	require.False(t, txn.savepointRollbackFailed.Load())
}

func TestWorkspaceSavepointRejectsUnsafeOffsets(t *testing.T) {
	for _, mutate := range []func(*Transaction){
		func(txn *Transaction) { txn.hasS3Op.Store(true) },
		func(txn *Transaction) { txn.SetHaveDDL(true) },
		func(txn *Transaction) { txn.offsets[0] = 1 },
		func(txn *Transaction) { txn.writes[0].typ = DELETE },
		func(txn *Transaction) { txn.savepoints[0].invalid = true },
	} {
		txn := &Transaction{}
		txn.CreateSavepoint("s")
		txn.offsets = []int{0}
		txn.statementID = 1
		txn.writes = []Entry{{typ: INSERT}}
		mutate(txn)
		found, abort, err := txn.RollbackToSavepoint(t.Context(), "s")
		require.True(t, found)
		require.False(t, abort)
		require.Error(t, err)
		require.Len(t, txn.writes, 1)
		require.Equal(t, 1, txn.statementID)

		// Releasing the failed marker cannot make its writes committable.
		require.True(t, txn.ReleaseSavepoint("s"))
		reqs, err := txn.Commit(t.Context())
		require.True(t, moerr.IsMoErrCode(err, moerr.ErrNotSupported))
		require.Empty(t, reqs)
	}
}
