// Copyright 2021 Matrix Origin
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

package frontend

import (
	"bytes"
	"context"
	"encoding/gob"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	"github.com/matrixorigin/matrixone/pkg/txn/client"
	"github.com/matrixorigin/matrixone/pkg/vm/engine"
	"github.com/stretchr/testify/require"
)

func TestReadOnlyTransactionState(t *testing.T) {
	ses, wire := newScalarSQLTestSession(t, 80)
	th := ses.GetTxnHandler()
	mode := func(active, readOnly bool) {
		t.Helper()
		gotActive, gotReadOnly := th.readOnlyMode()
		require.Equal(t, active, gotActive)
		require.Equal(t, readOnly, gotReadOnly)
		require.Equal(t, readOnly, th.GetServerStatus()&SERVER_STATUS_IN_TRANS_READONLY != 0)
	}
	rejected := func(sql string, number uint16, state string) {
		t.Helper()
		_, err := scalarSQLRequest(t, ses, wire, COM_QUERY, []byte(sql))
		var sqlErr *moerr.Error
		require.ErrorAs(t, err, &sqlErr, sql)
		require.Equal(t, number, sqlErr.MySQLCode(), sql)
		require.Equal(t, state, sqlErr.SqlState(), sql)
	}

	scalarSQL(t, ses, wire, "set autocommit=0")
	scalarSQL(t, ses, wire, "set transaction read only")
	scalarSQL(t, ses, wire, "select 1 + (select 2)")
	scalarSQL(t, ses, wire, "do 1, concat('a','b')")
	mode(false, false)
	scalarSQL(t, ses, wire, "begin")
	mode(true, true)
	rejected("set transaction read write", 1568, "25001")
	rejected("select nextval('s')", 1792, "25006")
	rejected("set @x = setval('s', 100, false)", 1792, "25006")
	scalarSQL(t, ses, wire, "set @x = 1")
	scalarSQL(t, ses, wire, "commit and chain")
	mode(true, true)
	scalarSQL(t, ses, wire, "rollback and chain")
	mode(true, true)
	scalarSQL(t, ses, wire, "rollback")
	mode(false, false)
	scalarSQL(t, ses, wire, "begin")
	mode(true, false)
	scalarSQL(t, ses, wire, "rollback")

	scalarSQL(t, ses, wire, "set session transaction read only")
	requireScalarText(t, scalarSQL(t, ses, wire, "select @@tx_read_only"), "1")
	scalarSQL(t, ses, wire, "rollback")
	scalarSQL(t, ses, wire, "start transaction read write")
	mode(true, false)
	scalarSQL(t, ses, wire, "commit and chain")
	mode(true, false)
	scalarSQL(t, ses, wire, "rollback")
	scalarSQL(t, ses, wire, "set @@tx_read_only=0")
	scalarSQL(t, ses, wire, "begin")
	mode(true, false)
	scalarSQL(t, ses, wire, "rollback")
	scalarSQL(t, ses, wire, "begin")
	mode(true, true)
	scalarSQL(t, ses, wire, "set session tx_read_only='OFF'")
	mode(true, true)
	scalarSQL(t, ses, wire, "rollback")
	scalarSQL(t, ses, wire, "begin")
	mode(true, false)
	scalarSQL(t, ses, wire, "rollback")
}

func TestReadOnlyTransactionMigration(t *testing.T) {
	ses, wire := newScalarSQLTestSession(t, 81)
	scalarSQL(t, ses, wire, "set transaction read only")
	_, err := exportMigrationSnapshot(ses, true)
	require.Error(t, err)
	scalarSQL(t, ses, wire, "set session transaction read only")
	_, err = exportMigrationSnapshot(ses, false)
	require.Error(t, err)
	payload, err := exportMigrationSnapshot(ses, true)
	require.NoError(t, err)
	var legacy struct {
		UserVars map[string]*UserDefinedVar
	}
	require.Error(t, gob.NewDecoder(bytes.NewReader(payload)).Decode(&legacy))
	snapshot, err := decodeMigrationSnapshot(payload)
	require.NoError(t, err)
	require.Equal(t, tree.ACCESS_MODE_READ_ONLY, snapshot.AccessMode)
	scalarSQL(t, ses, wire, "set session transaction read write")
	payload, err = exportMigrationSnapshot(ses, true)
	require.NoError(t, err)
	require.NoError(t, gob.NewDecoder(bytes.NewReader(payload)).Decode(&legacy))
	snapshot, err = decodeMigrationSnapshot(payload)
	require.NoError(t, err)
	require.Equal(t, tree.ACCESS_MODE_READ_WRITE, snapshot.AccessMode)
}

type failChainedTxnEngine struct {
	engine.Engine
}

func (failChainedTxnEngine) New(ctx context.Context, _ client.TxnOperator) error {
	return moerr.NewInternalError(ctx, "cannot initialize chained transaction")
}

func TestReadOnlyTransactionChainStartFailure(t *testing.T) {
	ses, wire := newScalarSQLTestSession(t, 82)
	th := ses.GetTxnHandler()
	storage := th.GetStorage()
	for _, statement := range []string{"commit and chain", "rollback and chain"} {
		scalarSQL(t, ses, wire, "start transaction read only")
		th.mu.Lock()
		th.storage = failChainedTxnEngine{Engine: storage}
		th.mu.Unlock()
		_, err := scalarSQLRequest(t, ses, wire, COM_QUERY, []byte(statement))
		th.mu.Lock()
		th.storage = storage
		th.mu.Unlock()
		require.ErrorContains(t, err, "cannot initialize chained transaction")
		require.False(t, th.InActiveTxn())
	}
}
