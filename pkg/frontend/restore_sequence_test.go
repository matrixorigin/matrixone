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
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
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
			masterSQL := fmt.Sprintf(checkTableIsMasterFormat, quoteSQLStringLiteral(info.dbName), quoteSQLStringLiteral(info.tblName))
			bh.sql2result[masterSQL] = newMrsForRestoreStringRows([]string{"db_name", "table_name"}, nil)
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

func TestRestoreSequenceHistory(t *testing.T) {
	const (
		source   = uint32(10)
		target   = uint32(20)
		ts       = int64(12345)
		typeSQL  = "select mo_show_visible_bin(atttyp, 2) from mo_catalog.mo_columns {MO_TS = 12345} where att_database = 'db' and att_relname = 's' and attname = 'last_seq_num'"
		stateSQL = "select `min_value`, `max_value`, `start_value`, `increment_value`, `cycle` from `db`.`s` {MO_TS = 12345}"
		ddl      = "create sequence `db`.`s` as BIGINT increment by -3 minvalue -100 maxvalue 1 start with -7 no cycle"
		copySQL  = "insert into `db`.`s` select * from `db`.`s` {MO_TS = 12345}"
	)
	snapshot := &plan.Snapshot{TS: &timestamp.Timestamp{PhysicalTime: ts}, Tenant: &plan.SnapshotTenant{TenantID: source}}
	newHistory := func() *sequenceRestoreExec {
		bh := &sequenceRestoreExec{backgroundExecTest: &backgroundExecTest{}}
		bh.init()
		bh.sql2result[buildTableInfoListSQL("db", "s", *snapshot.TS, source)] = newMrsForRestoreStringRows(
			[]string{"relname", "table_type", "relkind", "viewdef"}, [][]interface{}{{"s", "BASE TABLE", catalog.SystemSequenceRel, ""}})
		bh.sql2result[typeSQL] = newMrsForRestoreStringRows([]string{"type"}, [][]interface{}{{"BIGINT"}})
		bh.sql2result[stateSQL] = newMrsForRestoreStringRows(
			[]string{"min_value", "max_value", "start_value", "increment_value", "cycle"}, [][]interface{}{{"-100", "1", "-7", "-3", "false"}})
		return bh
	}

	t.Run("snapshot reads as historical tenant", func(t *testing.T) {
		bh := newHistory()
		infos, err := getTableInfos(defines.AttachAccountId(t.Context(), target), "", bh, snapshot, "db", "s")
		require.NoError(t, err)
		require.Len(t, infos, 1)
		require.Equal(t, ddl, infos[0].createSql)
		require.Equal(t, []uint32{source, source, source}, bh.executionAccountIDs)
	})

	t.Run("PITR replaces a view in the same account", func(t *testing.T) {
		ctx := defines.AttachAccountId(t.Context(), source)
		bh := newHistory()
		infos, err := getTableInfoWithPitr(ctx, "", bh, "pitr", ts, "db", "s")
		require.NoError(t, err)
		require.Len(t, infos, 1)
		require.Equal(t, ddl, infos[0].createSql)
		bh.sql2result[fmt.Sprintf(checkTableIsMasterFormat, "'db'", "'s'")] = newMrsForRestoreStringRows([]string{"db_name"}, nil)
		setCurrentRestoreObject(bh.backgroundExecTest, "db", "s", source, catalog.SystemViewRel)
		require.NoError(t, reCreateTableWithPitr(ctx, "", bh, "pitr", ts, infos[0]))
		require.Contains(t, bh.executedSQLs, "drop view if exists `db`.`s`")
		require.Equal(t, copySQL, bh.currentSql)
		require.Equal(t, source, bh.from)
		require.Equal(t, source, bh.to)
	})

	t.Run("timestamp restore replaces a table in the target account", func(t *testing.T) {
		ctx := defines.AttachAccountId(t.Context(), sysAccountID)
		bh := newHistory()
		info, err := getTableInfoFromTS(ctx, "", bh, "db", "s", ts, source, target)
		require.NoError(t, err)
		require.NotNil(t, info)
		require.Equal(t, ddl, info.createSql)
		require.Empty(t, bh.executionAccountIDs) // All historical reads use ExecRestore.
		require.Equal(t, source, bh.from)
		require.Equal(t, target, bh.to)
		// Require a new ExecRestore call for the data copy.
		bh.from, bh.to = 0, 0
		setCurrentRestoreObject(bh.backgroundExecTest, "db", "s", target, catalog.SystemOrdinaryRel)
		require.NoError(t, recreateTableFromTS(ctx, "", bh, info, ts, source, target))
		require.Contains(t, bh.executedSQLs, "drop table if exists `db`.`s`")
		require.Equal(t, copySQL, bh.currentSql)
		require.Equal(t, source, bh.from)
		require.Equal(t, target, bh.to)
	})

	for stage, query := range map[string]string{"type read error": typeSQL, "state read error": stateSQL} {
		t.Run(stage, func(t *testing.T) {
			bh := newHistory()
			bh.sql2err[query] = context.Canceled
			_, err := getTableInfos(t.Context(), "", bh, snapshot, "db", "s")
			require.ErrorIs(t, err, context.Canceled)
			require.Equal(t, query, bh.currentSql)
		})
	}

	for _, tc := range []struct {
		name, sql string
		rows      [][]interface{}
		code      uint16
	}{
		{"missing type", typeSQL, nil, moerr.ErrNoSuchTable},
		{"missing state", stateSQL, nil, moerr.ErrNoSuchTable},
		{"invalid cycle", stateSQL, [][]interface{}{{"-100", "1", "-7", "-3", "?"}}, moerr.ErrInternal},
	} {
		t.Run(tc.name, func(t *testing.T) {
			bh := newHistory()
			bh.sql2result[tc.sql].(*MysqlResultSet).Data = tc.rows
			_, err := getTableInfos(t.Context(), "", bh, snapshot, "db", "s")
			require.True(t, moerr.IsMoErrCode(err, tc.code), "%v", err)
			require.Equal(t, tc.sql, bh.currentSql)
		})
	}
}

func TestRestoreSequenceStopsOnError(t *testing.T) {
	ctx := defines.AttachAccountId(t.Context(), 10)
	info := &tableInfo{dbName: "db", tblName: "s", relKind: catalog.SystemSequenceRel, createSql: "create sequence `db`.`s`"}
	for i, stage := range []string{"lookup", "create", "delete initial row", "copy history"} {
		t.Run(stage, func(t *testing.T) {
			bh := &backgroundExecTest{}
			bh.init()
			lookup := setCurrentRestoreObject(bh, "db", "s", 10, "")
			steps := []string{
				lookup, info.createSql,
				"delete from `db`.`s` where true",
				"insert into `db`.`s` select * from `db`.`s` {MO_TS = 100}",
			}
			failure := moerr.NewInternalError(ctx, stage)
			bh.sql2err[steps[i]] = failure
			require.ErrorIs(t, restoreSequence(ctx, bh, info, 100, 10, 10), failure)
			require.Equal(t, steps[:i+1], bh.executedSQLs)
		})
	}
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
