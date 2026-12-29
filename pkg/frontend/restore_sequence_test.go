// Copyright 2021 - 2024 Matrix Origin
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
	"context"
	"fmt"
	"strings"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/defines"
	"github.com/matrixorigin/matrixone/pkg/pb/timestamp"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	"github.com/stretchr/testify/require"
)

func TestSequenceRestoreMetadataAndOrdering(t *testing.T) {
	t.Run("table enumeration includes sequences", func(t *testing.T) {
		whereClause := buildTableInfoListWhereClause("db1", "", uint32(sysAccountID))
		require.NotContains(t, whereClause,
			fmt.Sprintf("relkind != %s", quoteSQLStringLiteral(catalog.SystemSequenceRel)))
		require.Contains(t, whereClause, "relkind not in")
		require.Contains(t, whereClause,
			fmt.Sprintf("relkind != %s", quoteSQLStringLiteral(catalog.SystemPartitionRel)))
	})

	t.Run("sequence DDL is reconstructed from historical type and state", func(t *testing.T) {
		const snapshotTS = int64(12345)
		var queries []string
		query := func(_ context.Context, sql string, _ ...uint64) ([][]string, error) {
			queries = append(queries, sql)
			if strings.Contains(sql, "mo_catalog.mo_columns") {
				return [][]string{{"BIGINT UNSIGNED"}}, nil
			}
			return [][]string{{"1", "18446744073709551615", "11", "3", "1"}}, nil
		}

		createSQL, err := getCreateSequenceSQL(
			context.Background(), timestamp.Timestamp{PhysicalTime: snapshotTS}, "db-name", "seq-name", query)
		require.NoError(t, err)
		require.Equal(t,
			"create sequence `db-name`.`seq-name` as BIGINT UNSIGNED increment by 3 minvalue 1 maxvalue 18446744073709551615 start with 11 cycle",
			createSQL)
		require.Len(t, queries, 2)
		require.Contains(t, queries[0], "mo_catalog.mo_columns {MO_TS = 12345}")
		require.Contains(t, queries[1], "from `db-name`.`seq-name` {MO_TS = 12345}")
	})

	t.Run("sequences are restored before tables and views", func(t *testing.T) {
		ordinary := &tableInfo{tblName: "ordinary", relKind: catalog.SystemOrdinaryRel}
		sequence := &tableInfo{tblName: "sequence", relKind: catalog.SystemSequenceRel}
		viewInfo := &tableInfo{tblName: "view", relKind: catalog.SystemViewRel}

		ordered, err := fillTableCreateSQLsForRestore(t.Context(),
			"", "test", []*tableInfo{ordinary, sequence, viewInfo},
			func(tblInfo *tableInfo) (string, error) { return tblInfo.tblName, nil })
		require.NoError(t, err)
		require.Equal(t, []*tableInfo{sequence, ordinary, viewInfo}, ordered)
	})
}

func setCurrentRestoreObject(
	bh *backgroundExecTest,
	dbName string,
	tblName string,
	accountID uint32,
	relKind string,
) string {
	sql := buildTableInfoListSQL(dbName, tblName, timestamp.Timestamp{}, accountID)
	var rows [][]interface{}
	if relKind != "" {
		typ := "BASE TABLE"
		if relKind == catalog.SystemViewRel {
			typ = "VIEW"
		}
		rows = [][]interface{}{{tblName, typ, relKind, ""}}
	}
	bh.sql2result[sql] = newMrsForRestoreStringRows(
		[]string{"relname", "table_type", "relkind", "viewdef"}, rows)
	return sql
}

type sequenceRestoreExec struct {
	*backgroundExecTest
	from, to uint32
}

func (e *sequenceRestoreExec) ExecRestore(ctx context.Context, sql string, from, to uint32) error {
	e.from, e.to = from, to
	return e.backgroundExecTest.ExecRestore(ctx, sql, from, to)
}

func TestRecreateTableSequenceUsesHistoricalSourceAccount(t *testing.T) {
	const (
		snapshotTS = int64(12345)
		createSQL  = "create sequence `db1`.`seq1` as BIGINT increment by 3 minvalue 1 maxvalue 100 start with 7 no cycle"
	)

	for _, tc := range []struct {
		name    string
		invoker uint32
		source  uint32
		target  uint32
	}{
		{name: "sys invoked same account restore", invoker: 0, source: 10, target: 10},
		{name: "sys invoked cross account restore", invoker: 0, source: 10, target: 20},
		{name: "owner invoked same account restore", invoker: 10, source: 10, target: 10},
		{name: "system source control", invoker: 0, source: 0, target: 20},
	} {
		t.Run(tc.name, func(t *testing.T) {
			bh := &sequenceRestoreExec{backgroundExecTest: &backgroundExecTest{}}
			bh.init()
			currentObjectSQL := setCurrentRestoreObject(
				bh.backgroundExecTest, "db1", "seq1", tc.target, catalog.SystemSequenceRel)
			info := &tableInfo{
				dbName:    "db1",
				tblName:   "seq1",
				relKind:   catalog.SystemSequenceRel,
				createSql: createSQL,
			}
			ctx := defines.AttachAccountId(context.Background(), tc.invoker)

			require.NoError(t, recreateTable(ctx, "", bh, "snapshot1", info, tc.source, tc.target, snapshotTS))
			require.Equal(t, tc.source, bh.from)
			require.Equal(t, tc.target, bh.to)
			require.GreaterOrEqual(t, len(bh.executedSQLs), 5)
			require.Equal(t, []string{
				currentObjectSQL,
				"drop sequence if exists `db1`.`seq1`",
				createSQL,
				"delete from `db1`.`seq1` where true",
				"insert into `db1`.`seq1` select * from `db1`.`seq1` {MO_TS = 12345}",
			}, bh.executedSQLs[len(bh.executedSQLs)-5:])
		})
	}
}

func TestRestoreSequenceRequiresState(t *testing.T) {
	ctx := t.Context()
	info := &tableInfo{dbName: "db", tblName: "s", relKind: catalog.SystemSequenceRel}
	_, err := fillTableCreateSQLsForRestore(ctx, "", "snapshot", []*tableInfo{info},
		func(*tableInfo) (string, error) { return "", moerr.NewNoSuchTable(ctx, "db", "s") })
	require.True(t, moerr.IsMoErrCode(err, moerr.ErrNoSuchTable))
}

func TestRestoreSequenceDDLStaysInOuterTransaction(t *testing.T) {
	th := &TxnHandler{optionBits: OPTION_BEGIN, txnCtx: t.Context(), txnOp: &testTxnOp{}}
	for _, stmt := range []tree.Statement{&tree.CreateSequence{}, &tree.DropSequence{}} {
		exec := &ExecCtx{reqCtx: t.Context(), stmt: stmt}
		require.True(t, th.shouldFinishTxnUnsafe(exec))
		exec.reqCtx = context.WithValue(t.Context(), restoreSequenceDDLKey{}, true)
		require.False(t, th.shouldFinishTxnUnsafe(exec))
	}
}
