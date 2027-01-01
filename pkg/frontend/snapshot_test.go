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
	"encoding/hex"
	"errors"
	"fmt"
	"strings"
	"testing"

	"github.com/golang/mock/gomock"
	"github.com/prashantv/gostub"
	"github.com/smartystreets/goconvey/convey"
	"github.com/stretchr/testify/require"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/catalog/mvdefinition"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/common/pubsub"
	"github.com/matrixorigin/matrixone/pkg/common/runtime"
	"github.com/matrixorigin/matrixone/pkg/config"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/defines"
	mock_frontend "github.com/matrixorigin/matrixone/pkg/frontend/test"
	"github.com/matrixorigin/matrixone/pkg/pb/timestamp"
	"github.com/matrixorigin/matrixone/pkg/pb/txn"
	"github.com/matrixorigin/matrixone/pkg/sql/compile"
	sqlmongodb "github.com/matrixorigin/matrixone/pkg/sql/mongodb"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	"github.com/matrixorigin/matrixone/pkg/sql/plan"
	"github.com/matrixorigin/matrixone/pkg/util/json"
	"github.com/matrixorigin/matrixone/pkg/vm/engine"
)

type restoreServiceBackgroundExec struct {
	BackgroundExec
	service string
}

func (b *restoreServiceBackgroundExec) Service() string { return b.service }

func TestGetFkDepsFromTableInfos(t *testing.T) {
	tableInfos := []*tableInfo{
		{
			dbName:    "d",
			tblName:   "parent",
			typ:       "BASE TABLE",
			createSql: "create table `d`.`parent` (`id` int primary key)",
		},
		{
			dbName:  "d",
			tblName: "child",
			typ:     "BASE TABLE",
			createSql: "create table `d`.`child` (" +
				"`id` int primary key, `parent_id` int, " +
				"constraint `fk_child` foreign key (`parent_id`) " +
				"references `d`.`parent` (`id`))",
		},
		{
			dbName:  "d",
			tblName: "self_ref",
			typ:     "BASE TABLE",
			createSql: "create table `d`.`self_ref` (" +
				"`id` int primary key, `parent_id` int, " +
				"constraint `fk_self` foreign key (`parent_id`) " +
				"references `self_ref` (`id`))",
		},
		{
			dbName:    "d",
			tblName:   "v",
			typ:       view,
			createSql: "create view `d`.`v` as select 1",
		},
		{
			dbName:    "d",
			tblName:   "mv",
			typ:       materializedView,
			createSql: "create materialized view `d`.`mv` as select id from `d`.`parent`",
		},
		{
			dbName:    "d",
			tblName:   "seq",
			relKind:   catalog.SystemSequenceRel,
			createSql: "create sequence `d`.`seq` as bigint no cycle",
		},
	}

	deps, err := getFkDepsFromTableInfos(context.Background(), tableInfos)
	require.NoError(t, err)
	require.Equal(t, []string{genKey("d", "parent")}, deps[genKey("d", "child")])
	require.Equal(t, []string{genKey("d", "self_ref")}, deps[genKey("d", "self_ref")])
	require.NotContains(t, deps, genKey("d", "v"))
	require.NotContains(t, deps, genKey("d", "mv"))
	require.NotContains(t, deps, genKey("d", "seq"))
}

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

		ordered, err := fillTableCreateSQLsForRestore(
			"", "test", []*tableInfo{ordinary, sequence, viewInfo},
			func(tblInfo *tableInfo) (string, error) { return tblInfo.tblName, nil })
		require.NoError(t, err)
		require.Equal(t, []*tableInfo{sequence, ordinary, viewInfo}, ordered)
	})
}

func TestGetCreateSequenceSQLErrors(t *testing.T) {
	ctx := context.Background()
	wantErr := moerr.NewInternalErrorNoCtx("query failed")

	t.Run("type query error", func(t *testing.T) {
		_, err := getCreateSequenceSQL(ctx, timestamp.Timestamp{PhysicalTime: 42}, "db1", "seq1",
			func(context.Context, string, ...uint64) ([][]string, error) {
				return nil, wantErr
			})
		require.ErrorIs(t, err, wantErr)
	})

	t.Run("missing type metadata", func(t *testing.T) {
		_, err := getCreateSequenceSQL(ctx, timestamp.Timestamp{PhysicalTime: 42}, "db1", "seq1",
			func(context.Context, string, ...uint64) ([][]string, error) {
				return nil, nil
			})
		require.True(t, moerr.IsMoErrCode(err, moerr.ErrNoSuchTable))
	})

	t.Run("state query error", func(t *testing.T) {
		queryCount := 0
		_, err := getCreateSequenceSQL(ctx, timestamp.Timestamp{PhysicalTime: 42}, "db1", "seq1",
			func(context.Context, string, ...uint64) ([][]string, error) {
				queryCount++
				if queryCount == 1 {
					return [][]string{{"BIGINT"}}, nil
				}
				return nil, wantErr
			})
		require.ErrorIs(t, err, wantErr)
	})

	t.Run("missing state metadata", func(t *testing.T) {
		queryCount := 0
		_, err := getCreateSequenceSQL(ctx, timestamp.Timestamp{PhysicalTime: 42}, "db1", "seq1",
			func(context.Context, string, ...uint64) ([][]string, error) {
				queryCount++
				if queryCount == 1 {
					return [][]string{{"BIGINT"}}, nil
				}
				return nil, nil
			})
		require.True(t, moerr.IsMoErrCode(err, moerr.ErrNoSuchTable))
	})

	t.Run("invalid cycle state", func(t *testing.T) {
		queryCount := 0
		_, err := getCreateSequenceSQL(ctx, timestamp.Timestamp{PhysicalTime: 42}, "db1", "seq1",
			func(context.Context, string, ...uint64) ([][]string, error) {
				queryCount++
				if queryCount == 1 {
					return [][]string{{"BIGINT"}}, nil
				}
				return [][]string{{"1", "100", "7", "3", "invalid"}}, nil
			})
		require.ErrorContains(t, err, "invalid cycle state")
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

func TestMaterializedViewRestoreClassification(t *testing.T) {
	sql := buildTableInfoListSQL("db", "mv", timestamp.Timestamp{PhysicalTime: 42}, 7)
	require.NotContains(t, sql, "create materialized view")

	mv := &tableInfo{
		typ:     materializedView,
		tblName: "mv",
		viewDef: `{"Stmt":"create materialized view mv as select 1"}`,
	}
	createSQL, ok := materializedViewCreateSQL(mv)
	require.True(t, ok)
	require.Equal(t, "create materialized view mv as select 1", createSQL)
	require.True(t, isViewLike(mv))
	require.False(t, isMaterializedViewState(&tableInfo{tblName: "__mo_mv_state_mv"}))
	constraint, err := (&engine.ConstraintDef{Cts: []engine.Constraint{
		&engine.StreamConfigsDef{Configs: []*plan.Property{{
			Key: mvdefinition.OwnerProperty,
			Value: mvdefinition.EncodeOwner(mvdefinition.Owner{
				Format: mvdefinition.Format, TargetID: 10, Generation: 1, StateID: 42,
			}),
		}}},
	}}).MarshalBinary()
	require.NoError(t, err)
	require.True(t, materializedViewStateOwnerValid("42", hex.EncodeToString(constraint)))
	require.True(t, (&tableInfo{tblName: "__mo_mv_state_mv", mvState: true}).mvState)
	require.False(t, isMaterializedViewState(&tableInfo{tblName: "mv"}))
	require.Equal(t, "drop materialized view if exists `mv`", dropRestoreViewIfExistsSQL(mv))

	ordinary := &tableInfo{typ: view, tblName: "v", viewDef: `{"Stmt":"create view v as select 'create materialized view x'"}`}
	_, ok = materializedViewCreateSQL(ordinary)
	require.False(t, ok)
	require.Equal(t, "drop view if exists `v`", dropRestoreViewIfExistsSQL(ordinary))
}

func TestPartialRestoreMaterializedViewOrder(t *testing.T) {
	mv := &tableInfo{dbName: "db", tblName: "mv", typ: materializedView}
	v := &tableInfo{dbName: "db", tblName: "v", typ: view,
		createSql: "create view v as select * from mv"}
	state := &tableInfo{dbName: "db", tblName: "__mo_mv_state_mv", typ: materializedView, mvState: true}
	views := partialRestoreViews([]*tableInfo{v, state, mv})
	require.Len(t, views, 2)
	require.Same(t, mv, views[genKey("db", "mv")])
	stmt, err := parseViewCreateSQLForRestore(t.Context(), v, 1)
	require.NoError(t, err)
	defer freeStatements(stmt)
	deps := restoreMaterializedViewDependencies(stmt, "db", views)
	require.Equal(t, []string{genKey("db", "mv")}, deps)
	derived := &tableInfo{dbName: "db", tblName: "derived", typ: view, createSql: "create view derived as select * from (select id from mv) d"}
	derivedStmt, err := parseViewCreateSQLForRestore(t.Context(), derived, 1)
	require.NoError(t, err)
	defer freeStatements(derivedStmt)
	derivedDeps := restoreMaterializedViewDependencies(derivedStmt, "db", views)
	require.Equal(t, []string{genKey("db", "mv")}, derivedDeps)
	for _, tc := range []struct {
		name string
		sql  string
	}{
		{name: "cte", sql: "create view cte as with c as (select id from mv) select * from c"},
		{name: "scalar", sql: "create view scalar as select (select max(id) from mv) as id"},
		{name: "between", sql: "create view between_view as select id from src where id between (select min(id) from mv) and 10"},
		{name: "join_on", sql: "create view join_view as select src.id from src join other on src.id = (select min(id) from mv)"},
		{name: "is_true", sql: "create view truth as select id from src where exists(select 1 from mv) is true"},
		{name: "is_not_true", sql: "create view truth as select id from src where exists(select 1 from mv) is not true"},
		{name: "is_false", sql: "create view truth as select id from src where exists(select 1 from mv) is false"},
		{name: "is_not_false", sql: "create view truth as select id from src where exists(select 1 from mv) is not false"},
		{name: "is_unknown", sql: "create view truth as select id from src where exists(select 1 from mv) is unknown"},
		{name: "is_not_unknown", sql: "create view truth as select id from src where exists(select 1 from mv) is not unknown"},
		{name: "sample", sql: "create view sampled as select sample((select max(id) from mv), 1 rows) from src"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			info := &tableInfo{dbName: "db", tblName: tc.name, typ: view, createSql: tc.sql}
			parsed, err := parseViewCreateSQLForRestore(t.Context(), info, 1)
			require.NoError(t, err)
			defer freeStatements(parsed)
			require.Equal(t, []string{genKey("db", "mv")}, restoreMaterializedViewDependencies(parsed, "db", views))
		})
	}
	g := toposort{next: make(map[string][]string)}
	g.addVertex(genKey("db", "v"))
	g.addVertex(genKey("db", "mv"))
	for _, dep := range deps {
		g.addEdge(dep, genKey("db", "v"))
	}
	order, err := g.sort()
	require.NoError(t, err)
	require.Equal(t, []string{genKey("db", "mv"), genKey("db", "v")}, order)
}

func TestAnnotateMaterializedViewStatesRequiresCatalogOwnership(t *testing.T) {
	constraint, err := (&engine.ConstraintDef{Cts: []engine.Constraint{
		&engine.StreamConfigsDef{Configs: []*plan.Property{{
			Key: mvdefinition.OwnerProperty,
			Value: mvdefinition.EncodeOwner(mvdefinition.Owner{
				Format: mvdefinition.Format, TargetID: 10, Generation: 1, StateID: 42,
			}),
		}}},
	}}).MarshalBinary()
	require.NoError(t, err)

	infos := []*tableInfo{
		{dbName: "db", tblName: "__mo_mv_state_real"},
		{dbName: "db", tblName: "__mo_mv_state_public"},
	}
	err = annotateMaterializedViewStates(infos, "db", timestamp.Timestamp{PhysicalTime: 100}, 7,
		func(sql string, _ ...uint64) ([][]string, error) {
			if strings.Contains(sql, "__mo_mv_state_real") {
				return [][]string{{"42", hex.EncodeToString(constraint)}}, nil
			}
			return [][]string{{"43", ""}}, nil
		})
	require.NoError(t, err)
	require.True(t, isMaterializedViewState(infos[0]))
	require.False(t, isMaterializedViewState(infos[1]))
}

func TestRestoreSequenceState(t *testing.T) {
	ctx := defines.AttachAccountId(context.Background(), uint32(10))
	const createSQL = "create sequence `dst-db`.`seq` as BIGINT increment by 3 minvalue 1 maxvalue 100 start with 7 no cycle"
	currentObjectSQL := buildTableInfoListSQL("dst-db", "seq", timestamp.Timestamp{}, 20)

	t.Run("copies the exact historical state", func(t *testing.T) {
		bh := newBackgroundExecTest()
		setCurrentRestoreObject(bh, "dst-db", "seq", 20, catalog.SystemSequenceRel)
		err := restoreSequence(
			ctx, bh, createSQL,
			"src-db", "seq", "dst-db", "seq",
			timestamp.Timestamp{PhysicalTime: 12345}, 10, 20,
		)
		require.NoError(t, err)
		require.Equal(t, []string{
			currentObjectSQL,
			"drop sequence if exists `dst-db`.`seq`",
			createSQL,
			"delete from `dst-db`.`seq` where true",
			"insert into `dst-db`.`seq` select * from `src-db`.`seq` {MO_TS = 12345}",
		}, bh.executedSQLs)
	})

	t.Run("creates when the destination object is absent", func(t *testing.T) {
		bh := newBackgroundExecTest()
		setCurrentRestoreObject(bh, "dst-db", "seq", 20, "")

		err := restoreSequence(
			ctx, bh, createSQL,
			"src-db", "seq", "dst-db", "seq",
			timestamp.Timestamp{PhysicalTime: 12345}, 10, 20,
		)
		require.NoError(t, err)
		require.Equal(t, []string{
			currentObjectSQL,
			createSQL,
			"delete from `dst-db`.`seq` where true",
			"insert into `dst-db`.`seq` select * from `src-db`.`seq` {MO_TS = 12345}",
		}, bh.executedSQLs)
	})

	t.Run("stops when reading the destination object fails", func(t *testing.T) {
		bh := newBackgroundExecTest()
		wantErr := moerr.NewInternalErrorNoCtx("lookup failed")
		bh.sql2err[currentObjectSQL] = wantErr

		err := restoreSequence(
			ctx, bh, createSQL,
			"src-db", "seq", "dst-db", "seq",
			timestamp.Timestamp{PhysicalTime: 12345}, 10, 20,
		)
		require.ErrorIs(t, err, wantErr)
		require.Equal(t, []string{currentObjectSQL}, bh.executedSQLs)
	})

	t.Run("rejects ambiguous destination metadata", func(t *testing.T) {
		bh := newBackgroundExecTest()
		bh.sql2result[currentObjectSQL] = newMrsForRestoreStringRows(
			[]string{"relname", "table_type", "relkind", "viewdef"},
			[][]interface{}{
				{"seq", "BASE TABLE", catalog.SystemOrdinaryRel, ""},
				{"seq", "VIEW", catalog.SystemViewRel, ""},
			})

		err := restoreSequence(
			ctx, bh, createSQL,
			"src-db", "seq", "dst-db", "seq",
			timestamp.Timestamp{PhysicalTime: 12345}, 10, 20,
		)
		require.ErrorContains(t, err, "found 2 current objects named dst-db.seq during restore")
		require.Equal(t, []string{currentObjectSQL}, bh.executedSQLs)
	})

	t.Run("stops before copying state when creation fails", func(t *testing.T) {
		bh := newBackgroundExecTest()
		setCurrentRestoreObject(bh, "dst-db", "seq", 20, catalog.SystemSequenceRel)
		wantErr := moerr.NewInternalErrorNoCtx("create failed")
		bh.sql2err[createSQL] = wantErr

		err := restoreSequence(
			ctx, bh, createSQL,
			"src-db", "seq", "dst-db", "seq",
			timestamp.Timestamp{PhysicalTime: 12345}, 10, 20,
		)
		require.ErrorIs(t, err, wantErr)
		require.Equal(t, []string{
			currentObjectSQL,
			"drop sequence if exists `dst-db`.`seq`",
			createSQL,
		}, bh.executedSQLs)
	})

	t.Run("stops when dropping the destination fails", func(t *testing.T) {
		bh := newBackgroundExecTest()
		setCurrentRestoreObject(bh, "dst-db", "seq", 20, catalog.SystemSequenceRel)
		dropSQL := "drop sequence if exists `dst-db`.`seq`"
		wantErr := moerr.NewInternalErrorNoCtx("drop failed")
		bh.sql2err[dropSQL] = wantErr

		err := restoreSequence(
			ctx, bh, createSQL,
			"src-db", "seq", "dst-db", "seq",
			timestamp.Timestamp{PhysicalTime: 12345}, 10, 20,
		)
		require.ErrorIs(t, err, wantErr)
		require.Equal(t, []string{currentObjectSQL, dropSQL}, bh.executedSQLs)
	})

	t.Run("stops before copying state when delete fails", func(t *testing.T) {
		bh := newBackgroundExecTest()
		setCurrentRestoreObject(bh, "dst-db", "seq", 20, catalog.SystemSequenceRel)
		deleteSQL := "delete from `dst-db`.`seq` where true"
		wantErr := moerr.NewInternalErrorNoCtx("delete failed")
		bh.sql2err[deleteSQL] = wantErr

		err := restoreSequence(
			ctx, bh, createSQL,
			"src-db", "seq", "dst-db", "seq",
			timestamp.Timestamp{PhysicalTime: 12345}, 10, 20,
		)
		require.ErrorIs(t, err, wantErr)
		require.Equal(t, []string{
			currentObjectSQL,
			"drop sequence if exists `dst-db`.`seq`",
			createSQL,
			deleteSQL,
		}, bh.executedSQLs)
	})

	t.Run("returns the historical state copy error", func(t *testing.T) {
		bh := newBackgroundExecTest()
		setCurrentRestoreObject(bh, "dst-db", "seq", 20, catalog.SystemSequenceRel)
		copySQL := "insert into `dst-db`.`seq` select * from `src-db`.`seq` {MO_TS = 12345}"
		wantErr := moerr.NewInternalErrorNoCtx("copy failed")
		bh.sql2err[copySQL] = wantErr

		err := restoreSequence(
			ctx, bh, createSQL,
			"src-db", "seq", "dst-db", "seq",
			timestamp.Timestamp{PhysicalTime: 12345}, 10, 20,
		)
		require.ErrorIs(t, err, wantErr)
		require.Equal(t, []string{
			currentObjectSQL,
			"drop sequence if exists `dst-db`.`seq`",
			createSQL,
			"delete from `dst-db`.`seq` where true",
			copySQL,
		}, bh.executedSQLs)
	})
}

func TestSequenceRestoreEntryPoints(t *testing.T) {
	const (
		snapshotTS = int64(12345)
		createSQL  = "create sequence `db1`.`seq1` as BIGINT increment by 3 minvalue 1 maxvalue 100 start with 7 no cycle"
	)
	sequence := &tableInfo{
		dbName:        "db1",
		tblName:       "seq1",
		relKind:       catalog.SystemSequenceRel,
		createSql:     createSQL,
		sourceAccount: 10,
	}
	accountCtx := defines.AttachAccountId(context.Background(), uint32(10))

	tests := []struct {
		name        string
		toAccountID uint32
		currentKind string
		wantDropSQL string
		run         func(BackgroundExec) error
	}{
		{
			name:        "same-account snapshot restore replaces a table",
			toAccountID: 10,
			currentKind: catalog.SystemOrdinaryRel,
			wantDropSQL: "drop table if exists `db1`.`seq1`",
			run: func(bh BackgroundExec) error {
				return recreateTable(accountCtx, "", bh, "snapshot1", sequence, 10, snapshotTS, false)
			},
		},
		{
			name:        "PITR restore replaces a view",
			toAccountID: 10,
			currentKind: catalog.SystemViewRel,
			wantDropSQL: "drop view if exists `db1`.`seq1`",
			run: func(bh BackgroundExec) error {
				return reCreateTableWithPitr(accountCtx, "", bh, "pitr1", snapshotTS, sequence, false)
			},
		},
		{
			name:        "cross-account snapshot restore replaces a sequence",
			toAccountID: 20,
			currentKind: catalog.SystemSequenceRel,
			wantDropSQL: "drop sequence if exists `db1`.`seq1`",
			run: func(bh BackgroundExec) error {
				return recreateTableFromTS(context.Background(), "", bh, sequence, snapshotTS, 10, 20)
			},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			bh := newBackgroundExecTest()
			currentObjectSQL := setCurrentRestoreObject(
				bh, "db1", "seq1", tc.toAccountID, tc.currentKind)

			require.NoError(t, tc.run(bh))
			require.Equal(t, []string{
				currentObjectSQL,
				tc.wantDropSQL,
				createSQL,
				"delete from `db1`.`seq1` where true",
				"insert into `db1`.`seq1` select * from `db1`.`seq1` {MO_TS = 12345}",
			}, bh.executedSQLs)
		})
	}

	t.Run("account identity is required", func(t *testing.T) {
		bh := newBackgroundExecTest()

		err := recreateTable(context.Background(), "", bh, "snapshot1", sequence, 10, snapshotTS, false)
		require.Error(t, err)
		require.Empty(t, bh.executedSQLs)

		err = reCreateTableWithPitr(context.Background(), "", bh, "pitr1", snapshotTS, sequence, false)
		require.Error(t, err)
		require.Empty(t, bh.executedSQLs)
	})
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
				dbName:        "db1",
				tblName:       "seq1",
				relKind:       catalog.SystemSequenceRel,
				createSql:     createSQL,
				sourceAccount: tc.source,
			}
			ctx := defines.AttachAccountId(context.Background(), tc.invoker)

			require.NoError(t, recreateTable(ctx, "", bh, "snapshot1", info, tc.target, snapshotTS, false))
			require.Equal(t, tc.source, bh.from)
			require.Equal(t, tc.target, bh.to)
			require.Equal(t, []string{
				currentObjectSQL,
				"drop sequence if exists `db1`.`seq1`",
				createSQL,
				"delete from `db1`.`seq1` where true",
				"insert into `db1`.`seq1` select * from `db1`.`seq1` {MO_TS = 12345}",
			}, bh.executedSQLs)
		})
	}
}

func TestMongoDBMappingsFollowExternalTableRestoreSkipPolicy(t *testing.T) {
	info := &tableInfo{dbName: moCatalog, tblName: sqlmongodb.TableMappings, typ: "BASE TABLE"}
	for _, accountID := range []uint32{sysAccountID, 7} {
		require.True(t, needSkipTable(accountID, moCatalog, sqlmongodb.TableMappings))
		require.True(t, needSkipSystemTable(accountID, info))
	}
	require.Equal(t, systemCatalogRestoreSkip, systemCatalogRestorePolicies[sqlmongodb.TableMappings])
}

func TestViewMetadataTablesAreRebuiltDuringRestore(t *testing.T) {
	for _, tableName := range []string{catalog.MO_VIEW_DEPENDENCIES, catalog.MO_VIEW_REFRESH} {
		require.Equal(t, systemCatalogRestoreSkip, systemCatalogRestorePolicies[tableName])
		require.True(t, needSkipTable(sysAccountID, moCatalog, tableName))
		require.True(t, needSkipSystemTable(sysAccountID, &tableInfo{
			dbName: moCatalog, tblName: tableName, typ: clusterTable,
		}))
	}
}

func TestInvalidateAccountViewMetadataUsesSystemContextAndPropagatesErrors(t *testing.T) {

	ses := newTestSession(t)
	t.Cleanup(ses.Close)

	t.Run("capability disabled", func(t *testing.T) {
		bh := newBackgroundExecTest()
		require.NoError(t, invalidateAccountViewMetadata(context.Background(), ses, bh, 42))
		require.Equal(t, compile.ViewMetadataRequireRevalidationSQL(), bh.executedSQLs)
		require.Equal(t, []uint32{0, 0, 0, 0}, bh.executionAccountIDs)
		require.Equal(t, []bool{true, true, true, true}, bh.systemCTELimits)
		require.Contains(t, bh.executedSQLs[2], "REVALIDATE_REQUIRED")
	})

	t.Run("success", func(t *testing.T) {
		bh := newBackgroundExecTest()
		require.NoError(t, invalidateAccountViewMetadataEnabled(context.Background(), bh, 42))
		require.Len(t, bh.executedSQLs, 3)
		require.Equal(t, []uint32{0, 0, 0}, bh.executionAccountIDs)
		require.Equal(t, []bool{false, false, true}, bh.systemCTELimits)
		require.Equal(t, []string{catalog.SnapshotLifecycleGateSQL, catalog.ViewMetadataLifecycleGateSQL}, bh.executedSQLs[:2])
		require.Contains(t, bh.executedSQLs[2], "d.source_account_id=42")
	})

	t.Run("gate failure", func(t *testing.T) {
		bh := newBackgroundExecTest()
		testErr := moerr.NewInternalErrorNoCtx("gate failed")
		bh.sql2err[catalog.ViewMetadataLifecycleGateSQL] = testErr
		require.ErrorIs(t, invalidateAccountViewMetadataEnabled(context.Background(), bh, 42), testErr)
		require.Len(t, bh.executedSQLs, 2)
	})

	t.Run("closure failure", func(t *testing.T) {
		bh := newBackgroundExecTest()
		testErr := moerr.NewInternalErrorNoCtx("closure failed")
		// The generation is time-derived, so fail the mutation after both gates.
		bh.sql2err[catalog.ViewMetadataLifecycleGateSQL] = nil
		bhFailure := &failViewMutationBackgroundExec{backgroundExecTest: bh, err: testErr}
		require.ErrorIs(t, invalidateAccountViewMetadataEnabled(context.Background(), bhFailure, 42), testErr)
	})
}

func TestPrepareViewMetadataMutationCatalogCompatibilityAndFailures(t *testing.T) {

	ses := newTestSession(t)
	t.Cleanup(ses.Close)
	statements := compile.ViewMetadataRequireRevalidationSQL()

	for i, table := range []string{catalog.MO_FEATURE_REGISTRY, catalog.MO_VIEW_REFRESH, catalog.MO_VIEW_DEPENDENCIES} {
		t.Run("typed missing "+table+" remains compatible", func(t *testing.T) {
			bh := newBackgroundExecTest()
			bh.sql2err[statements[i]] = moerr.NewNoSuchTableNoCtx("mo_catalog", table)
			enabled, err := prepareViewMetadataMutation(context.Background(), bh, ses.GetService())
			require.NoError(t, err)
			require.False(t, enabled)
			require.Equal(t, statements[:i+1], bh.executedSQLs)
		})
	}

	t.Run("ordinary failure aborts mutation", func(t *testing.T) {
		bh := newBackgroundExecTest()
		testErr := moerr.NewInternalErrorNoCtx("marker failed")
		bh.sql2err[statements[2]] = testErr
		enabled, err := prepareViewMetadataMutation(context.Background(), bh, ses.GetService())
		require.False(t, enabled)
		require.ErrorIs(t, err, testErr)
		require.Equal(t, statements[:3], bh.executedSQLs)
	})
}

func TestPublicationInvalidationPersistsMarkerWhenCapabilityIsClosed(t *testing.T) {

	ses := newTestSession(t)
	t.Cleanup(ses.Close)
	bh := newBackgroundExecTest()
	require.NoError(t, invalidatePublicationViewMetadata(context.Background(), bh, ses.GetService(),
		&pubsub.PubInfo{PubAccountId: 7, DbId: 11}))
	require.Equal(t, compile.ViewMetadataRequireRevalidationSQL(), bh.executedSQLs)
	for _, sql := range bh.executedSQLs {
		require.NotContains(t, sql, "source_database_id=11")
	}
}

func TestReconcileAccountViewMetadataUsesSystemContext(t *testing.T) {

	ses := newTestSession(t)
	t.Cleanup(ses.Close)
	bh := newBackgroundExecTest()
	require.NoError(t, reconcileAccountViewMetadataEnabled(context.Background(), bh, 42))
	require.Len(t, bh.executedSQLs, 5)
	require.Equal(t, []string{catalog.SnapshotLifecycleGateSQL, catalog.ViewMetadataLifecycleGateSQL}, bh.executedSQLs[:2])
	require.Contains(t, bh.executedSQLs[2], "delete from mo_catalog.mo_view_dependencies")
	require.Contains(t, bh.executedSQLs[3], "delete from mo_catalog.mo_view_refresh")
	require.Contains(t, bh.executedSQLs[4], "where t.account_id=42")
	require.Equal(t, []uint32{0, 0, 0, 0, 0}, bh.executionAccountIDs)
	require.Equal(t, []bool{true, true, true, true, true}, bh.systemCTELimits)
}

func TestLockViewMetadataLifecycleUsesSystemContextWithoutMutatingCaller(t *testing.T) {
	callerCtx := defines.AttachAccountId(context.Background(), 42)
	callerAccountID, err := defines.GetAccountId(callerCtx)
	require.NoError(t, err)

	bh := newBackgroundExecTest()
	require.NoError(t, lockViewMetadataLifecycle(callerCtx, bh))
	require.Equal(t,
		[]string{catalog.SnapshotLifecycleGateSQL, catalog.ViewMetadataLifecycleGateSQL},
		bh.executedSQLs)
	require.Equal(t, []uint32{uint32(sysAccountID), uint32(sysAccountID)}, bh.executionAccountIDs)

	afterAccountID, err := defines.GetAccountId(callerCtx)
	require.NoError(t, err)
	require.Equal(t, callerAccountID, afterAccountID)
}

func TestSharedLifecycleLocksAcquireLocalGateBeforeSQL(t *testing.T) {
	callerCtx := defines.AttachAccountId(context.Background(), 42)
	var acquired [][]accountLifecycleGate
	originalAcquire := acquireAccountLifecycleSharedGates
	acquireAccountLifecycleSharedGates = func(
		_ context.Context,
		_ *Session,
		_ BackgroundExec,
		gates ...accountLifecycleGate,
	) error {
		acquired = append(acquired, append([]accountLifecycleGate(nil), gates...))
		return nil
	}
	t.Cleanup(func() { acquireAccountLifecycleSharedGates = originalAcquire })

	snapshotExec := newBackgroundExecTest()
	require.NoError(t, lockSnapshotLifecycleShared(callerCtx, nil, snapshotExec))
	require.Equal(t, []string{catalog.SnapshotLifecycleSharedGateSQL}, snapshotExec.executedSQLs)
	require.Equal(t, []bool{false}, snapshotExec.lockWriterFair)

	viewExec := newBackgroundExecTest()
	require.NoError(t, lockViewMetadataLifecycleShared(callerCtx, nil, viewExec))
	require.Equal(t,
		[]string{catalog.SnapshotLifecycleSharedGateSQL, catalog.ViewMetadataLifecycleSharedGateSQL},
		viewExec.executedSQLs)
	require.Equal(t, []bool{false, false}, viewExec.lockWriterFair)
	require.Equal(t, [][]accountLifecycleGate{
		{accountLifecycleSnapshotGate},
		{accountLifecycleSnapshotGate, accountLifecycleViewGate},
	}, acquired)

	require.False(t, defines.IsLockWriterFair(callerCtx),
		"the lifecycle helper must not mutate the caller context")
}

type failViewMutationBackgroundExec struct {
	*backgroundExecTest
	err error
}

func (e *failViewMutationBackgroundExec) Exec(ctx context.Context, sql string) error {
	if err := e.backgroundExecTest.Exec(ctx, sql); err != nil {
		return err
	}
	if len(e.executedSQLs) == 3 {
		return e.err
	}
	return nil
}

func TestMergeFkDepsDeduplicatesSources(t *testing.T) {
	child := genKey("d", "child")
	parent := genKey("d", "parent")
	otherParent := genKey("d", "other_parent")
	dst := map[string][]string{child: {parent}}
	src := map[string][]string{child: {parent, otherParent}}

	mergeFkDeps(dst, src)

	require.Equal(t, []string{parent, otherParent}, dst[child])
}

func TestFkTablesTopoSortUsesSchemaWhenCatalogRowsAreMissing(t *testing.T) {
	const dbName = "legacy"
	bh := newBackgroundExecTest()
	bh.sql2result["select db_name, table_name, refer_db_name, refer_table_name "+
		"from mo_catalog.mo_foreign_keys where db_name = 'legacy'"] = newMrsForPitrRecord(nil)

	tableInfos := []*tableInfo{
		{
			dbName:    dbName,
			tblName:   "parent",
			typ:       "BASE TABLE",
			createSql: "create table `legacy`.`parent` (`id` int primary key)",
		},
		{
			dbName:  dbName,
			tblName: "child",
			typ:     "BASE TABLE",
			createSql: "create table `legacy`.`child` (" +
				"`id` int primary key, `parent_id` int, " +
				"constraint `fk_legacy` foreign key (`parent_id`) " +
				"references `legacy`.`parent` (`id`))",
		},
	}

	sorted, err := fkTablesTopoSort(
		context.Background(),
		bh,
		nil,
		dbName,
		"",
		tableInfos,
	)
	require.NoError(t, err)
	require.Equal(
		t,
		[]string{genKey(dbName, "parent"), genKey(dbName, "child")},
		sorted,
	)
}

func TestHistoricalRestoreTopoSortUsesSchemaWhenCatalogRowsAreMissing(t *testing.T) {
	const (
		dbName = "legacy"
		ts     = int64(100)
	)
	tableInfos := []*tableInfo{
		{
			dbName:    dbName,
			tblName:   "parent",
			typ:       "BASE TABLE",
			createSql: "create table `legacy`.`parent` (`id` int primary key)",
		},
		{
			dbName:  dbName,
			tblName: "child",
			typ:     "BASE TABLE",
			createSql: "create table `legacy`.`child` (" +
				"`id` int primary key, `parent_id` int, " +
				"constraint `fk_legacy` foreign key (`parent_id`) " +
				"references `legacy`.`parent` (`id`))",
		},
	}
	want := []string{genKey(dbName, "parent"), genKey(dbName, "child")}
	catalogSQL := fmt.Sprintf(
		"select db_name, table_name, refer_db_name, refer_table_name "+
			"from mo_catalog.mo_foreign_keys {MO_TS = %d} where db_name = '%s'",
		ts,
		dbName,
	)

	t.Run("pitr", func(t *testing.T) {
		bh := newBackgroundExecTest()
		bh.sql2result[catalogSQL] = newMrsForPitrRecord(nil)

		sorted, err := fkTablesTopoSortInPitrRestore(
			context.Background(),
			bh,
			ts,
			dbName,
			"",
			tableInfos,
		)
		require.NoError(t, err)
		require.Equal(t, want, sorted)
	})

	t.Run("dropped account timestamp restore", func(t *testing.T) {
		bh := newBackgroundExecTest()
		bh.sql2result[catalogSQL] = newMrsForPitrRecord(nil)

		sorted, err := fkTablesTopoSortWithTS(
			context.Background(),
			bh,
			dbName,
			"",
			ts,
			0,
			0,
			tableInfos,
		)
		require.NoError(t, err)
		require.Equal(t, want, sorted)
	})
}

func TestCheckRestorePrivEnforcesDatabaseSnapshotScope(t *testing.T) {
	ctx := context.Background()
	ses := &Session{feSessionImpl: feSessionImpl{
		tenant: &TenantInfo{Tenant: "tenant"},
	}}
	snapshot := &snapshotRecord{
		level:        tree.SNAPSHOTLEVELDATABASE.String(),
		accountName:  "tenant",
		databaseName: "source_db",
	}
	stmt := &tree.RestoreSnapShot{
		Level:        tree.RESTORELEVELTABLE,
		AccountName:  "tenant",
		DatabaseName: "source_db",
		TableName:    "table",
	}

	require.NoError(t, checkRestorePriv(ctx, ses, snapshot, stmt))

	stmt.DatabaseName = "other_db"
	err := checkRestorePriv(ctx, ses, snapshot, stmt)
	require.EqualError(t, err, "internal error: databaseName(other_db) does not match snapshot.databaseName(source_db)")
}

func TestCollectRestoreSourceTableInfos(t *testing.T) {
	t.Run("database restore reads only the selected table", func(t *testing.T) {
		var listed bool
		var requestedDB, requestedTable string
		tableInfos, err := collectRestoreSourceTableInfos(
			"db1",
			"child",
			func() ([]string, error) {
				listed = true
				return nil, nil
			},
			func(dbName string, tblName string) ([]*tableInfo, error) {
				requestedDB, requestedTable = dbName, tblName
				return []*tableInfo{{dbName: dbName, tblName: tblName}}, nil
			},
		)
		require.NoError(t, err)
		require.False(t, listed)
		require.Equal(t, "db1", requestedDB)
		require.Equal(t, "child", requestedTable)
		require.Len(t, tableInfos, 1)
	})

	t.Run("account restore reads every user database", func(t *testing.T) {
		var requested []string
		tableInfos, err := collectRestoreSourceTableInfos(
			"",
			"",
			func() ([]string, error) {
				return []string{moCatalog, "db1", "db2"}, nil
			},
			func(dbName string, tblName string) ([]*tableInfo, error) {
				require.Empty(t, tblName)
				requested = append(requested, dbName)
				return []*tableInfo{{dbName: dbName, tblName: "t"}}, nil
			},
		)
		require.NoError(t, err)
		require.Equal(t, []string{"db1", "db2"}, requested)
		require.Len(t, tableInfos, 2)
	})
}

func TestResolveSnapshotDatabaseID(t *testing.T) {
	bh := newBackgroundExecTest()
	const sysSQL = "select dat_id from mo_catalog.mo_database where datname = 'shared' and account_id = 0;"
	const tenantSQL = "select dat_id from mo_catalog.mo_database where datname = 'shared' and account_id = 42;"
	bh.sql2result[sysSQL] = newMrsForCheckDatabase([][]interface{}{{uint64(101)}})
	bh.sql2result[tenantSQL] = newMrsForCheckDatabase([][]interface{}{{uint64(202)}})

	ctx := defines.AttachAccountId(t.Context(), 0)
	id, err := resolveSnapshotDatabaseID(ctx, bh, "shared")
	require.NoError(t, err)
	require.Equal(t, uint64(101), id)
	routed := defines.AttachAccountId(ctx, 42)
	id, err = resolveSnapshotDatabaseID(routed, bh, "shared")
	require.NoError(t, err)
	require.Equal(t, uint64(202), id)

	bh.sql2result[sysSQL] = newMrsForCheckDatabase(nil)
	_, err = resolveSnapshotDatabaseID(ctx, bh, "shared")
	require.ErrorContains(t, err, "database shared does not exist")
	bh.sql2result[sysSQL] = newMrsForCheckDatabase([][]interface{}{{uint64(101)}, {uint64(303)}})
	_, err = resolveSnapshotDatabaseID(ctx, bh, "shared")
	require.ErrorContains(t, err, "ambiguous snapshot database")
	_, err = resolveSnapshotDatabaseID(t.Context(), bh, "shared")
	require.Error(t, err)
	require.Equal(t, []string{sysSQL, tenantSQL, sysSQL, sysSQL}, bh.executedSQLs)
}

func TestShowDatabasesAtTSDoesNotResolveSnapshotMetadata(t *testing.T) {
	const (
		snapshotTS = int64(100)
		accountID  = uint32(42)
	)
	sql := fmt.Sprintf("show databases {MO_TS = %d}", snapshotTS)
	bh := newBackgroundExecTest()
	bh.sql2result[sql] = newMrsForSqlForShowDatabases([][]interface{}{
		{"db1"},
		{"db2"},
	})

	dbNames, err := showDatabasesAtTS(context.Background(), "", bh, snapshotTS, accountID)

	require.NoError(t, err)
	require.Equal(t, []string{"db1", "db2"}, dbNames)
	require.Equal(t, []string{sql}, bh.executedSQLs)
}

func TestRestoreExternalTableSnapshotAndFromTS(t *testing.T) {
	convey.Convey("snapshot bulk restore skips external table", t, func() {
		ctx := context.WithValue(context.TODO(), defines.TenantIDKey{}, uint32(sysAccountID))
		bh := newBackgroundExecTest()
		const (
			snapshotName = "sp_ext"
			dbName       = "db1"
			snapshotTs   = int64(100)
		)

		bh.sql2result[fmt.Sprintf("select datname, dat_createsql, dat_type from mo_catalog.mo_database {MO_TS = %d} where datname = '%s' and account_id = 0", snapshotTs, dbName)] =
			newMrsForRestoreStringRows([]string{"datname", "dat_createsql", "dat_type"}, [][]interface{}{{dbName, "create database db1", ""}})
		bh.sql2result[fmt.Sprintf(checkDatabaseIsMasterFormat, quoteSQLStringLiteral(dbName), quoteSQLStringLiteral(dbName))] = newMrsForRestoreStringRows([]string{"db_name"}, nil)
		bh.sql2result[fmt.Sprintf(getPubInfoSql, uint32(sysAccountID))+" and database_name = 'db1'"] = newMrsForRestoreStringRows([]string{"account_id"}, nil)
		bh.sql2result[getPubInfoWithPitr(snapshotTs, uint32(sysAccountID), dbName)] = newMrsForRestoreStringRows([]string{"account_id"}, nil)
		bh.sql2result[buildTableInfoListSQL(dbName, "", timestamp.Timestamp{PhysicalTime: snapshotTs}, uint32(sysAccountID))] =
			newMrsForRestoreStringRows([]string{"relname", "table_type", "relkind", "viewdef"}, [][]interface{}{
				{"base_t", "BASE TABLE", "r"},
				{"hive_ext", "BASE TABLE", catalog.SystemExternalRel},
			})
		bh.sql2result[fmt.Sprintf("show create table `%s`.`base_t` {MO_TS = %d}", dbName, snapshotTs)] =
			newMrsForRestoreStringRows([]string{"Table", "Create Table"}, [][]interface{}{{"base_t", "create table base_t (id int)"}})
		bh.sql2result[fmt.Sprintf("show create table `%s`.`hive_ext` {MO_TS = %d}", dbName, snapshotTs)] =
			newMrsForRestoreStringRows([]string{"Table", "Create Table"}, [][]interface{}{{"hive_ext", "create external table hive_ext (id int)"}})
		bh.sql2result[fmt.Sprintf(checkTableIsMasterFormat, quoteSQLStringLiteral(dbName), quoteSQLStringLiteral("base_t"))] = newMrsForRestoreStringRows([]string{"db_name"}, nil)

		recreated, err := restoreToDatabaseOrTable(ctx, "", bh, snapshotName, dbName, "", uint32(sysAccountID), map[string]*tableInfo{}, map[string]*tableInfo{}, snapshotTs, uint32(sysAccountID), false, nil, nil)
		convey.So(err, convey.ShouldBeNil)
		convey.So(recreated, convey.ShouldBeTrue)
		convey.So(restoreTestExecutedSQLContains(bh, restoreTableDataByTsSQL(dbName, "base_t", snapshotTs)), convey.ShouldBeTrue)
		convey.So(restoreTestExecutedSQLContains(bh, "hive_ext` clone"), convey.ShouldBeFalse)
	})

	convey.Convey("snapshot table restore rejects explicit external table", t, func() {
		ctx := context.WithValue(context.TODO(), defines.TenantIDKey{}, uint32(sysAccountID))
		bh := newBackgroundExecTest()
		const (
			snapshotName = "sp_ext"
			dbName       = "db1"
			tblName      = "hive_ext"
			snapshotTs   = int64(100)
		)

		bh.sql2result[fmt.Sprintf("select datname, dat_createsql, dat_type from mo_catalog.mo_database {MO_TS = %d} where datname = '%s' and account_id = 0", snapshotTs, dbName)] =
			newMrsForRestoreStringRows([]string{"datname", "dat_createsql", "dat_type"}, [][]interface{}{{dbName, "create database db1", ""}})
		bh.sql2result[buildTableInfoListSQL(dbName, tblName, timestamp.Timestamp{PhysicalTime: snapshotTs}, uint32(sysAccountID))] =
			newMrsForRestoreStringRows([]string{"relname", "table_type", "relkind", "viewdef"}, [][]interface{}{{tblName, "BASE TABLE", catalog.SystemExternalRel}})
		bh.sql2result[fmt.Sprintf("show create table `%s`.`%s` {MO_TS = %d}", dbName, tblName, snapshotTs)] =
			newMrsForRestoreStringRows([]string{"Table", "Create Table"}, [][]interface{}{{tblName, "create external table hive_ext (id int)"}})

		recreated, err := restoreToDatabaseOrTable(ctx, "", bh, snapshotName, dbName, tblName, uint32(sysAccountID), map[string]*tableInfo{}, map[string]*tableInfo{}, snapshotTs, uint32(sysAccountID), false, nil, nil)
		convey.So(err, convey.ShouldNotBeNil)
		convey.So(recreated, convey.ShouldBeFalse)
		convey.So(err.Error(), convey.ShouldContainSubstring, "external table db1.hive_ext cannot be restored from snapshot")
		convey.So(restoreTestExecutedSQLContains(bh, "hive_ext` clone"), convey.ShouldBeFalse)
	})

	convey.Convey("restore from TS bulk path skips external table", t, func() {
		ctx := context.WithValue(context.TODO(), defines.TenantIDKey{}, uint32(sysAccountID))
		bh := newBackgroundExecTest()
		const (
			dbName      = "db1"
			snapshotTs  = int64(100)
			fromAccount = uint32(10)
			toAccount   = uint32(20)
		)

		bh.sql2result[fmt.Sprintf("select datname, dat_createsql, dat_type from mo_catalog.mo_database {MO_TS = %d } where datname = '%s' and account_id = %d", snapshotTs, dbName, fromAccount)] =
			newMrsForRestoreStringRows([]string{"datname", "dat_createsql", "dat_type"}, [][]interface{}{{dbName, "create database db1", ""}})
		bh.sql2result[fmt.Sprintf(checkDatabaseIsMasterFormat, quoteSQLStringLiteral(dbName), quoteSQLStringLiteral(dbName))] = newMrsForRestoreStringRows([]string{"db_name"}, nil)
		bh.sql2result[fmt.Sprintf(getPubInfoSql, toAccount)+" and database_name = 'db1'"] = newMrsForRestoreStringRows([]string{"account_id"}, nil)
		bh.sql2result[buildTableInfoListSQL(dbName, "", timestamp.Timestamp{PhysicalTime: snapshotTs}, fromAccount)] =
			newMrsForRestoreStringRows([]string{"relname", "table_type", "relkind", "viewdef"}, [][]interface{}{
				{"base_t", "BASE TABLE", "r"},
				{"hive_ext", "BASE TABLE", catalog.SystemExternalRel},
			})
		bh.sql2result[fmt.Sprintf("show create table `%s`.`base_t` {MO_TS = %d}", dbName, snapshotTs)] =
			newMrsForRestoreStringRows([]string{"Table", "Create Table"}, [][]interface{}{{"base_t", "create table base_t (id int)"}})
		bh.sql2result[fmt.Sprintf("show create table `%s`.`hive_ext` {MO_TS = %d}", dbName, snapshotTs)] =
			newMrsForRestoreStringRows([]string{"Table", "Create Table"}, [][]interface{}{{"hive_ext", "create external table hive_ext (id int)"}})

		err := restoreDatabaseFromTS(ctx, "", bh, dbName, snapshotTs, fromAccount, toAccount, map[string]*tableInfo{}, map[string]*tableInfo{}, false, nil)
		convey.So(err, convey.ShouldBeNil)
		convey.So(restoreTestExecutedSQLContains(bh, restoreTableDataByTsSQL(dbName, "base_t", snapshotTs)), convey.ShouldBeTrue)
		convey.So(restoreTestExecutedSQLContains(bh, "hive_ext` clone"), convey.ShouldBeFalse)
	})
}

func TestRestorePitrExternalTable(t *testing.T) {
	convey.Convey("PITR bulk restore skips external table", t, func() {
		ctx := context.WithValue(context.TODO(), defines.TenantIDKey{}, uint32(sysAccountID))
		bh := newBackgroundExecTest()
		const (
			pitrName = "pitr_ext"
			dbName   = "db1"
			ts       = int64(100)
		)

		bh.sql2result[fmt.Sprintf("select datname, dat_createsql, dat_type from mo_catalog.mo_database {MO_TS = %d} where datname = '%s' and account_id = 0", ts, dbName)] =
			newMrsForRestoreStringRows([]string{"datname", "dat_createsql", "dat_type"}, [][]interface{}{{dbName, "create database db1", ""}})
		bh.sql2result[fmt.Sprintf(checkDatabaseIsMasterFormat, quoteSQLStringLiteral(dbName), quoteSQLStringLiteral(dbName))] = newMrsForRestoreStringRows([]string{"db_name"}, nil)
		bh.sql2result[fmt.Sprintf(getPubInfoSql, uint32(sysAccountID))+" and database_name = 'db1'"] = newMrsForRestoreStringRows([]string{"account_id"}, nil)
		bh.sql2result[buildTableInfoListSQL(dbName, "", timestamp.Timestamp{PhysicalTime: ts}, uint32(sysAccountID))] =
			newMrsForRestoreStringRows([]string{"relname", "table_type", "relkind", "viewdef"}, [][]interface{}{
				{"base_t", "BASE TABLE", "r"},
				{"hive_ext", "BASE TABLE", catalog.SystemExternalRel},
			})
		bh.sql2result[fmt.Sprintf("show create table `%s`.`base_t` {MO_TS = %d}", dbName, ts)] =
			newMrsForRestoreStringRows([]string{"Table", "Create Table"}, [][]interface{}{{"base_t", "create table base_t (id int)"}})
		bh.sql2result[fmt.Sprintf("show create table `%s`.`hive_ext` {MO_TS = %d}", dbName, ts)] =
			newMrsForRestoreStringRows([]string{"Table", "Create Table"}, [][]interface{}{{"hive_ext", "create external table hive_ext (id int)"}})
		bh.sql2result[fmt.Sprintf(checkTableIsMasterFormat, quoteSQLStringLiteral(dbName), quoteSQLStringLiteral("base_t"))] = newMrsForRestoreStringRows([]string{"db_name"}, nil)
		bh.sql2result[getPubInfoWithPitr(ts, uint32(sysAccountID), dbName)] = newMrsForRestoreStringRows([]string{"account_id"}, nil)

		_, err := restoreToDatabaseOrTableWithPitr(ctx, "", bh, pitrName, ts, dbName, "", map[string]*tableInfo{}, map[string]*tableInfo{}, uint32(sysAccountID), nil)
		convey.So(err, convey.ShouldBeNil)
		convey.So(restoreTestExecutedSQLContains(bh, restoreTableDataByTsSQL(dbName, "base_t", ts)), convey.ShouldBeTrue)
		convey.So(restoreTestExecutedSQLContains(bh, "hive_ext` clone"), convey.ShouldBeFalse)
	})

	convey.Convey("PITR table restore rejects explicit external table", t, func() {
		ctx := context.WithValue(context.TODO(), defines.TenantIDKey{}, uint32(sysAccountID))
		bh := newBackgroundExecTest()
		const (
			pitrName = "pitr_ext"
			dbName   = "db1"
			tblName  = "hive_ext"
			ts       = int64(100)
		)

		bh.sql2result[fmt.Sprintf("select datname, dat_createsql, dat_type from mo_catalog.mo_database {MO_TS = %d} where datname = '%s' and account_id = 0", ts, dbName)] =
			newMrsForRestoreStringRows([]string{"datname", "dat_createsql", "dat_type"}, [][]interface{}{{dbName, "create database db1", ""}})
		bh.sql2result[buildTableInfoListSQL(dbName, tblName, timestamp.Timestamp{PhysicalTime: ts}, uint32(sysAccountID))] =
			newMrsForRestoreStringRows([]string{"relname", "table_type", "relkind", "viewdef"}, [][]interface{}{{tblName, "BASE TABLE", catalog.SystemExternalRel}})
		bh.sql2result[fmt.Sprintf("show create table `%s`.`%s` {MO_TS = %d}", dbName, tblName, ts)] =
			newMrsForRestoreStringRows([]string{"Table", "Create Table"}, [][]interface{}{{tblName, "create external table hive_ext (id int)"}})

		_, err := restoreToDatabaseOrTableWithPitr(ctx, "", bh, pitrName, ts, dbName, tblName, map[string]*tableInfo{}, map[string]*tableInfo{}, uint32(sysAccountID), nil)
		convey.So(err, convey.ShouldNotBeNil)
		convey.So(err.Error(), convey.ShouldContainSubstring, "external table db1.hive_ext cannot be restored from pitr")
		convey.So(restoreTestExecutedSQLContains(bh, "hive_ext` clone"), convey.ShouldBeFalse)
	})
}

func TestMarkedDatabaseRestoreRejectsBeforeDestructiveWorkBelowCapability(t *testing.T) {
	setProtocolVersionForTest(t, "", defines.MORPCVersion74)
	ctx := defines.AttachAccountId(context.Background(), uint32(sysAccountID))
	const (
		dbName       = "issue26068_restore"
		snapshotName = "issue26068_snapshot"
		pitrName     = "issue26068_pitr"
		ts           = int64(100)
	)

	tests := []struct {
		name  string
		query string
		run   func(BackgroundExec) error
	}{
		{
			name: "snapshot",
			query: fmt.Sprintf(
				"select datname, dat_createsql, dat_type from mo_catalog.mo_database {MO_TS = %d} where datname = '%s' and account_id = 0",
				ts, dbName,
			),
			run: func(bh BackgroundExec) error {
				_, err := restoreToDatabaseOrTable(
					ctx, "", bh, snapshotName, dbName, "", uint32(sysAccountID),
					map[string]*tableInfo{}, map[string]*tableInfo{}, ts,
					uint32(sysAccountID), false, nil, nil,
				)
				return err
			},
		},
		{
			name: "timestamp restore",
			query: fmt.Sprintf(
				"select datname, dat_createsql, dat_type from mo_catalog.mo_database {MO_TS = %d } where datname = '%s' and account_id = 0",
				ts, dbName,
			),
			run: func(bh BackgroundExec) error {
				return restoreDatabaseFromTS(
					ctx, "", bh, dbName, ts, uint32(sysAccountID), uint32(sysAccountID),
					map[string]*tableInfo{}, map[string]*tableInfo{}, false, nil,
				)
			},
		},
		{
			name: "pitr",
			query: fmt.Sprintf(
				"select datname, dat_createsql, dat_type from mo_catalog.mo_database {MO_TS = %d} where datname = '%s' and account_id = 0",
				ts, dbName,
			),
			run: func(bh BackgroundExec) error {
				_, err := restoreToDatabaseOrTableWithPitr(
					ctx, "", bh, pitrName, ts, dbName, "",
					map[string]*tableInfo{}, map[string]*tableInfo{}, uint32(sysAccountID), nil,
				)
				return err
			},
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			bh := newBackgroundExecTest()
			bh.sql2result[test.query] = newMrsForRestoreStringRows(
				[]string{"datname", "dat_createsql", "dat_type"},
				[][]interface{}{{dbName, "create database " + dbName, catalog.SystemDBTypeDataBranch}},
			)

			err := test.run(bh)
			require.ErrorContains(t, err, "requires MORPC protocol version 75")
			require.Equal(t, []string{test.query}, bh.executedSQLs)
		})
	}
}

func TestMarkedAccountRestorePreflightsBeforeDestructiveWorkBelowCapability(t *testing.T) {
	setProtocolVersionForTest(t, "", defines.MORPCVersion74)
	ctx := defines.AttachAccountId(context.Background(), uint32(sysAccountID))
	const (
		dbName       = "issue26068_restore"
		snapshotName = "issue26068_snapshot"
		pitrName     = "issue26068_pitr"
		ts           = int64(100)
	)

	tests := []struct {
		name      string
		showSQL   string
		createSQL string
		run       func(BackgroundExec) error
	}{
		{
			name:      "snapshot account",
			showSQL:   "show databases {snapshot = '" + snapshotName + "'}",
			createSQL: fmt.Sprintf("select datname, dat_createsql, dat_type from mo_catalog.mo_database {MO_TS = %d} where datname = '%s' and account_id = 0", ts, dbName),
			run: func(bh BackgroundExec) error {
				return preflightLogicalRestoreAccountFromSnapshot(
					ctx, "", bh, snapshotName, ts, uint32(sysAccountID),
				)
			},
		},
		{
			name:      "timestamp account",
			showSQL:   fmt.Sprintf("show databases {MO_TS = %d}", ts),
			createSQL: fmt.Sprintf("select datname, dat_createsql, dat_type from mo_catalog.mo_database {MO_TS = %d } where datname = '%s' and account_id = 0", ts, dbName),
			run: func(bh BackgroundExec) error {
				return preflightLogicalRestoreAccountFromTS(
					ctx, "", bh, ts, uint32(sysAccountID), uint32(sysAccountID),
				)
			},
		},
		{
			name:      "pitr account",
			showSQL:   fmt.Sprintf("show databases {MO_TS = %d}", ts),
			createSQL: fmt.Sprintf("select datname, dat_createsql, dat_type from mo_catalog.mo_database {MO_TS = %d} where datname = '%s' and account_id = 0", ts, dbName),
			run: func(bh BackgroundExec) error {
				return preflightRestorePitrEntry(
					ctx, "", bh, pitrName, ts, tree.RESTORELEVELACCOUNT, "", uint32(sysAccountID),
				)
			},
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			bh := newBackgroundExecTest()
			cdcSQL := fmt.Sprintf("select attname from mo_catalog.mo_columns {MO_TS = %d} where account_id = 0 and att_database = 'mo_catalog' and att_relname = 'mo_cdc_watermark' and attname in ('source_table_id','owner_generation','pending_source_table_id','target_identity')", ts)
			bh.sql2result[cdcSQL] = newMrsForRestoreStringRows([]string{"attname"}, [][]interface{}{{"source_table_id"}, {"owner_generation"}, {"pending_source_table_id"}, {"target_identity"}})
			cdcTaskSQL := registerEmptyHistoricalCDCTasks(bh, ts, sysAccountID)
			bh.sql2result[test.showSQL] = newMrsForSqlForShowDatabases([][]interface{}{{dbName}})
			bh.sql2result[test.createSQL] = newMrsForRestoreStringRows(
				[]string{"datname", "dat_createsql", "dat_type"},
				[][]interface{}{{dbName, "create database " + dbName, catalog.SystemDBTypeDataBranch}},
			)

			err := test.run(bh)
			require.ErrorContains(t, err, "requires MORPC protocol version 75")
			expected := []string{test.showSQL, test.createSQL}
			if test.name == "pitr account" {
				expected = append([]string{cdcSQL, cdcTaskSQL}, expected...)
			}
			require.Equal(t, expected, bh.executedSQLs)
		})
	}
}

func TestClusterRestorePreflightsBeforeAccountSideEffects(t *testing.T) {
	setProtocolVersionForTest(t, "", defines.MORPCVersion74)

	ses := newTestSession(t)
	defer ses.Close()

	const (
		snapshotName = "issue26068_cluster"
		dbName       = "marked_branch"
		snapshotTS   = int64(100)
		sourceID     = uint32(1)
	)
	ctx := defines.AttachAccountId(context.Background(), uint32(sysAccountID))
	bh := newBackgroundExecTest()

	currentAccountsSQL := getCurrentExistsAccountsFmt
	pastAccountsSQL := fmt.Sprintf(getPastAccountsFmt, snapshotTS)
	showDatabasesSQL := fmt.Sprintf("show databases {MO_TS = %d}", snapshotTS)
	createDatabaseSQL := fmt.Sprintf(
		"select datname, dat_createsql, dat_type from mo_catalog.mo_database {MO_TS = %d } where datname = '%s' and account_id = %d",
		snapshotTS, dbName, sourceID,
	)
	bh.sql2result[currentAccountsSQL] = newMrsForRestoreStringRows(
		[]string{"account_id", "account_name"},
		[][]interface{}{{"1", "source"}, {"2", "must_not_be_dropped"}},
	)
	bh.sql2result[pastAccountsSQL] = newMrsForRestoreStringRows(
		[]string{"account_id", "account_name", "admin_name", "comments"},
		[][]interface{}{{"1", "source", "admin", ""}},
	)
	cdcTaskSQL := registerEmptyHistoricalCDCTasks(bh, snapshotTS, sourceID)
	icebergTablesSQL := "select relname from mo_catalog.mo_tables {MO_TS = 100} where account_id = 1 and reldatabase = 'mo_catalog' and relname in ('mo_iceberg_catalogs','mo_iceberg_principal_map','mo_iceberg_residency_policy','mo_iceberg_tables','mo_iceberg_refs','mo_iceberg_publish_jobs','mo_iceberg_orphan_files','mo_iceberg_maintenance_jobs')"
	bh.sql2result[icebergTablesSQL] = newMrsForRestoreStringRows([]string{"relname"}, nil)
	targetIcebergQueries := make([]string, 0, 8)
	for _, table := range []string{"mo_iceberg_catalogs", "mo_iceberg_principal_map", "mo_iceberg_residency_policy", "mo_iceberg_tables", "mo_iceberg_refs", "mo_iceberg_publish_jobs", "mo_iceberg_orphan_files", "mo_iceberg_maintenance_jobs"} {
		query := fmt.Sprintf("select '1' from %s limit 1", qualifiedTableName(moCatalog, table))
		targetIcebergQueries = append(targetIcebergQueries, query)
		bh.sql2result[query] = newMrsForRestoreStringRows([]string{"1"}, nil)
	}
	bh.sql2result[showDatabasesSQL] = newMrsForSqlForShowDatabases(
		[][]interface{}{{dbName}},
	)
	bh.sql2result[createDatabaseSQL] = newMrsForRestoreStringRows(
		[]string{"datname", "dat_createsql", "dat_type"},
		[][]interface{}{{dbName, "create database " + dbName, catalog.SystemDBTypeDataBranch}},
	)

	var retiredAccountIDs []uint32
	err := restoreToCluster(
		ctx, ses, bh, snapshotName, snapshotTS, &retiredAccountIDs,
	)
	require.ErrorContains(t, err, "requires MORPC protocol version 75")
	require.Empty(t, retiredAccountIDs)
	expected := make([]string, 0, 6+len(targetIcebergQueries))
	expected = append(expected, currentAccountsSQL, pastAccountsSQL, cdcTaskSQL, icebergTablesSQL)
	expected = append(expected, targetIcebergQueries...)
	expected = append(expected, showDatabasesSQL, createDatabaseSQL)
	require.Equal(t, expected, bh.executedSQLs)
}

func TestMarkedTableSnapshotRestorePreflightsBeforeFkSideEffects(t *testing.T) {
	setProtocolVersionForTest(t, "", defines.MORPCVersion74)
	ses, bh, ctx := newPitrLifecycleTestSession(t)
	const (
		snapshotName = "issue26068_table_snapshot"
		dbName       = "marked_branch"
		tableName    = "child"
		snapshotTS   = int64(100)
	)

	snapshotSQL := fmt.Sprintf("select * from mo_catalog.mo_snapshots where sname = '%s'", snapshotName)
	createDatabaseSQL := fmt.Sprintf(
		"select datname, dat_createsql, dat_type from mo_catalog.mo_database {MO_TS = %d} where datname = '%s' and account_id = 0",
		snapshotTS, dbName,
	)
	historicalIcebergSQL := "select relname, rel_createsql from mo_catalog.mo_tables {MO_TS = 100} where account_id = 0 and reldatabase = 'marked_branch' and relkind = 'e' and relname = 'child'"
	currentIcebergSQL := "select relname, rel_createsql from mo_catalog.mo_tables where account_id = 0 and reldatabase = 'marked_branch' and relkind = 'e' and relname = 'child'"
	bh.sql2result[historicalIcebergSQL] = newMrsForRestoreStringRows([]string{"relname", "rel_createsql"}, nil)
	bh.sql2result[currentIcebergSQL] = newMrsForRestoreStringRows([]string{"relname", "rel_createsql"}, nil)
	fkSQL := "select db_name, table_name, refer_db_name, refer_table_name from " +
		"mo_catalog.mo_foreign_keys where db_name = 'marked_branch' and table_name = 'child'"
	bh.sql2result[snapshotSQL] = newMrsForSnapshotRecord(
		"snapshot-id", snapshotName, snapshotTS, tree.SNAPSHOTLEVELTABLE.String(),
		sysAccountName, dbName, tableName, 1,
	)
	bh.sql2result[createDatabaseSQL] = newMrsForRestoreStringRows(
		[]string{"datname", "dat_createsql", "dat_type"},
		[][]interface{}{{dbName, "create database " + dbName, catalog.SystemDBTypeDataBranch}},
	)
	bh.sql2result[fkSQL] = newMrsForRestoreStringRows(
		[]string{"db_name", "table_name", "refer_db_name", "refer_table_name"},
		[][]interface{}{{dbName, tableName, dbName, "parent"}},
	)

	_, err := doRestoreSnapshot(ctx, ses, &tree.RestoreSnapShot{
		Level:        tree.RESTORELEVELTABLE,
		SnapShotName: tree.Identifier(snapshotName),
		DatabaseName: tree.Identifier(dbName),
		TableName:    tree.Identifier(tableName),
	})
	require.ErrorContains(t, err, "requires MORPC protocol version 75")
	require.Contains(t, bh.executedSQLs, createDatabaseSQL)
	require.Contains(t, bh.executedSQLs, "rollback;")
	require.NotContains(t, bh.executedSQLs, "commit;")
	require.NotContains(t, bh.executedSQLs, fkSQL)
	for _, sql := range bh.executedSQLs {
		require.NotContains(t, strings.ToLower(sql), "mo_foreign_keys")
		require.NotContains(t, strings.ToLower(sql), "drop table")
		require.NotContains(t, strings.ToLower(sql), "create database")
	}
}

func TestMarkedDatabaseRestorePreservesIdentityAtCapability(t *testing.T) {
	setProtocolVersionForTest(t, "", defines.MORPCVersion75)
	ctx := defines.AttachAccountId(context.Background(), uint32(sysAccountID))
	const (
		dbName       = "issue26068_restore"
		snapshotName = "issue26068_snapshot"
		pitrName     = "issue26068_pitr"
		ts           = int64(100)
	)
	createSQL := createDatabaseIfNotExistsSQL(dbName)
	masterSQL := fmt.Sprintf(
		checkDatabaseIsMasterFormat,
		quoteSQLStringLiteral(dbName), quoteSQLStringLiteral(dbName),
	)
	publicationSQL := fmt.Sprintf(getPubInfoSql, uint32(sysAccountID)) +
		" and database_name = '" + dbName + "'"

	tests := []struct {
		name      string
		query     string
		tablesSQL string
		prepare   func(*backgroundExecTest)
		run       func(BackgroundExec) error
	}{
		{
			name: "snapshot",
			query: fmt.Sprintf(
				"select datname, dat_createsql, dat_type from mo_catalog.mo_database {MO_TS = %d} where datname = '%s' and account_id = 0",
				ts, dbName,
			),
			tablesSQL: buildTableInfoListSQL(dbName, "", timestamp.Timestamp{PhysicalTime: ts}, uint32(sysAccountID)),
			run: func(bh BackgroundExec) error {
				_, err := restoreToDatabaseOrTable(
					ctx, "", bh, snapshotName, dbName, "", uint32(sysAccountID),
					map[string]*tableInfo{}, map[string]*tableInfo{}, ts,
					uint32(sysAccountID), false, nil, nil,
				)
				return err
			},
		},
		{
			name: "timestamp restore",
			query: fmt.Sprintf(
				"select datname, dat_createsql, dat_type from mo_catalog.mo_database {MO_TS = %d } where datname = '%s' and account_id = 0",
				ts, dbName,
			),
			tablesSQL: buildTableInfoListSQL(dbName, "", timestamp.Timestamp{PhysicalTime: ts}, uint32(sysAccountID)),
			run: func(bh BackgroundExec) error {
				return restoreDatabaseFromTS(
					ctx, "", bh, dbName, ts, uint32(sysAccountID), uint32(sysAccountID),
					map[string]*tableInfo{}, map[string]*tableInfo{}, false, nil,
				)
			},
		},
		{
			name: "pitr",
			query: fmt.Sprintf(
				"select datname, dat_createsql, dat_type from mo_catalog.mo_database {MO_TS = %d} where datname = '%s' and account_id = 0",
				ts, dbName,
			),
			tablesSQL: buildTableInfoListSQL(dbName, "", timestamp.Timestamp{PhysicalTime: ts}, uint32(sysAccountID)),
			prepare: func(bh *backgroundExecTest) {
				bh.sql2result[getPubInfoWithPitr(ts, uint32(sysAccountID), dbName)] =
					newMrsForRestoreStringRows([]string{"account_id"}, nil)
			},
			run: func(bh BackgroundExec) error {
				_, err := restoreToDatabaseOrTableWithPitr(
					ctx, "", bh, pitrName, ts, dbName, "",
					map[string]*tableInfo{}, map[string]*tableInfo{}, uint32(sysAccountID), nil,
				)
				return err
			},
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			bh := newBackgroundExecTest()
			bh.sql2result[test.query] = newMrsForRestoreStringRows(
				[]string{"datname", "dat_createsql", "dat_type"},
				[][]interface{}{{dbName, "create database " + dbName, catalog.SystemDBTypeDataBranch}},
			)
			bh.sql2result[masterSQL] = newMrsForRestoreStringRows([]string{"db_name"}, nil)
			bh.sql2result[publicationSQL] = newMrsForRestoreStringRows([]string{"account_id"}, nil)
			// PITR replays publications in its core; snapshot replay belongs to
			// the top-level DATABASE operation, not these shared workers.
			bh.sql2result[getPubInfoWithPitr(ts, uint32(sysAccountID), dbName)] =
				newMrsForRestoreStringRows([]string{"account_id"}, nil)
			bh.sql2result[test.tablesSQL] = newMrsForRestoreStringRows(
				[]string{"relname", "table_type", "relkind", "viewdef"}, nil,
			)
			if test.prepare != nil {
				test.prepare(bh)
			}

			require.NoError(t, test.run(bh))
			if test.name != "pitr" {
				require.NotContains(t, bh.executedSQLs, getPubInfoWithPitr(ts, uint32(sysAccountID), dbName))
			}
			createIndex := -1
			for i, sql := range bh.executedSQLs {
				if sql == createSQL {
					createIndex = i
					break
				}
			}
			require.NotEqual(t, -1, createIndex)
			require.Equal(t, catalog.SystemDBTypeDataBranch, bh.executionDatabaseTypes[createIndex])
		})
	}
}

func TestRestoreExternalTableDefensiveCloneGuards(t *testing.T) {
	convey.Convey("recreate helpers reject external table before executing SQL", t, func() {
		ctx := context.WithValue(context.TODO(), defines.TenantIDKey{}, uint32(sysAccountID))
		tblInfo := &tableInfo{dbName: "db1", tblName: "hive_ext", relKind: catalog.SystemExternalRel}

		bh := newBackgroundExecTest()
		err := recreateTable(ctx, "", bh, "sp_ext", tblInfo, uint32(sysAccountID), 100, false)
		convey.So(err, convey.ShouldNotBeNil)
		convey.So(err.Error(), convey.ShouldContainSubstring, "external table db1.hive_ext cannot be restored from snapshot")
		convey.So(len(bh.executedSQLs), convey.ShouldEqual, 0)

		bh = &backgroundExecTest{}
		bh.init()
		err = reCreateTableWithPitr(ctx, "", bh, "pitr_ext", 100, tblInfo, false)
		convey.So(err, convey.ShouldNotBeNil)
		convey.So(err.Error(), convey.ShouldContainSubstring, "external table db1.hive_ext cannot be restored from pitr")
		convey.So(len(bh.executedSQLs), convey.ShouldEqual, 0)

		bh = &backgroundExecTest{}
		bh.init()
		err = recreateTableFromTS(ctx, "", bh, tblInfo, 100, 10, 20)
		convey.So(err, convey.ShouldNotBeNil)
		convey.So(err.Error(), convey.ShouldContainSubstring, "external table db1.hive_ext cannot be restored from snapshot")
		convey.So(len(bh.executedSQLs), convey.ShouldEqual, 0)
	})
}

func TestRecreateTableReferencedByForeignKey(t *testing.T) {
	ctx := defines.AttachAccountId(context.Background(), uint32(sysAccountID))
	tblInfo := &tableInfo{
		dbName:    "db1",
		tblName:   "parent",
		relKind:   catalog.SystemOrdinaryRel,
		createSql: "create table `db1`.`parent` (`id` int primary key)",
	}
	masterSQL := fmt.Sprintf(
		checkTableIsMasterFormat,
		quoteSQLStringLiteral(tblInfo.dbName),
		quoteSQLStringLiteral(tblInfo.tblName),
	)

	for _, tc := range []struct {
		name              string
		rejectMasterTable bool
		wantErr           bool
	}{
		{name: "explicit table restore rejects the referenced table", rejectMasterTable: true, wantErr: true},
		{name: "bulk restore keeps skipping the referenced table", rejectMasterTable: false, wantErr: false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			bh := newBackgroundExecTest()
			bh.sql2result[masterSQL] = newMrsForRestoreStringRows(
				[]string{"db_name"},
				[][]interface{}{{"db1"}},
			)

			err := recreateTable(ctx, "", bh, "snapshot", tblInfo, uint32(sysAccountID), 100, tc.rejectMasterTable)
			if tc.wantErr {
				require.EqualError(t, err, "not supported: can not restore table 'db1.parent' referenced by some foreign key constraint")
			} else {
				require.NoError(t, err)
			}
			require.Equal(t, []string{masterSQL}, bh.executedSQLs)
		})
	}

	t.Run("propagates foreign key lookup errors", func(t *testing.T) {
		bh := newBackgroundExecTest()
		wantErr := errors.New("check foreign key failed")
		bh.sql2err[masterSQL] = wantErr

		err := recreateTable(ctx, "", bh, "snapshot", tblInfo, uint32(sysAccountID), 100, false)
		require.ErrorIs(t, err, wantErr)
		require.Equal(t, []string{masterSQL}, bh.executedSQLs)
	})
}

func TestValidateRestoreTableTarget(t *testing.T) {
	ctx := context.Background()
	masterSQL := fmt.Sprintf(
		checkTableIsMasterFormat,
		quoteSQLStringLiteral("db1"),
		quoteSQLStringLiteral("parent"),
	)

	t.Run("rejects referenced table", func(t *testing.T) {
		bh := newBackgroundExecTest()
		bh.sql2result[masterSQL] = newMrsForRestoreStringRows(
			[]string{"db_name"},
			[][]interface{}{{"db1"}},
		)

		err := validateRestoreTableTarget(ctx, "", bh, "snapshot", "db1", "parent", uint32(sysAccountID))
		require.EqualError(t, err, "not supported: can not restore table 'db1.parent' referenced by some foreign key constraint")
		require.Equal(t, []string{masterSQL}, bh.executedSQLs)
		require.Equal(t, []uint32{uint32(sysAccountID)}, bh.executionAccountIDs)
	})

	t.Run("allows table without foreign key dependents", func(t *testing.T) {
		bh := newBackgroundExecTest()
		bh.sql2result[masterSQL] = newMrsForRestoreStringRows([]string{"db_name"}, nil)

		err := validateRestoreTableTarget(ctx, "", bh, "snapshot", "db1", "parent", uint32(sysAccountID))
		require.NoError(t, err)
		require.Equal(t, []string{masterSQL}, bh.executedSQLs)
		require.Equal(t, []uint32{uint32(sysAccountID)}, bh.executionAccountIDs)
	})

	t.Run("propagates foreign key lookup errors", func(t *testing.T) {
		bh := newBackgroundExecTest()
		wantErr := errors.New("check foreign key failed")
		bh.sql2err[masterSQL] = wantErr

		err := validateRestoreTableTarget(ctx, "", bh, "snapshot", "db1", "parent", uint32(sysAccountID))
		require.ErrorIs(t, err, wantErr)
		require.Equal(t, []string{masterSQL}, bh.executedSQLs)
		require.Equal(t, []uint32{uint32(sysAccountID)}, bh.executionAccountIDs)
	})
}

func TestRestoreTablesWithFkRejectsReferencedTable(t *testing.T) {
	ctx := defines.AttachAccountId(context.Background(), uint32(sysAccountID))
	tblInfo := &tableInfo{
		dbName:  "db1",
		tblName: "parent",
		relKind: catalog.SystemOrdinaryRel,
	}
	key := genKey(tblInfo.dbName, tblInfo.tblName)
	masterSQL := fmt.Sprintf(
		checkTableIsMasterFormat,
		quoteSQLStringLiteral(tblInfo.dbName),
		quoteSQLStringLiteral(tblInfo.tblName),
	)

	bh := newBackgroundExecTest()
	bh.sql2result[masterSQL] = newMrsForRestoreStringRows(
		[]string{"db_name"},
		[][]interface{}{{tblInfo.dbName}},
	)

	err := restoreTablesWithFk(
		ctx,
		"",
		bh,
		"snapshot",
		[]string{key},
		map[string]*tableInfo{key: tblInfo},
		uint32(sysAccountID),
		100,
		true,
	)
	require.EqualError(t, err, "not supported: can not restore table 'db1.parent' referenced by some foreign key constraint")
	require.Equal(t, []string{masterSQL}, bh.executedSQLs)
}

func TestRestoreTableRejectsReferencedTableBeforeMutation(t *testing.T) {

	ses := newTestSession(t)
	t.Cleanup(ses.Close)

	bh := newBackgroundExecTest()
	const (
		snapshotName = "snapshot"
		dbName       = "db1"
		tblName      = "parent"
	)
	snapshotSQL := fmt.Sprintf("%s where sname = '%s'", getSnapshotFormat, snapshotName)
	masterSQL := fmt.Sprintf(
		checkTableIsMasterFormat,
		quoteSQLStringLiteral(dbName),
		quoteSQLStringLiteral(tblName),
	)
	bh.sql2result[snapshotSQL] = newMrsForSnapshotRecord(
		"snapshot-id",
		snapshotName,
		100,
		tree.SNAPSHOTLEVELTABLE.String(),
		sysAccountName,
		dbName,
		tblName,
		0,
	)
	// Source metadata validation precedes destructive work at every protocol;
	// this legacy snapshot has no durable-default relation yet.
	const historicalIcebergSQL = "select relname, rel_createsql from mo_catalog.mo_tables {MO_TS = 100} where account_id = 0 and reldatabase = 'db1' and relkind = 'e' and relname = 'parent'"
	const currentIcebergSQL = "select relname, rel_createsql from mo_catalog.mo_tables where account_id = 0 and reldatabase = 'db1' and relkind = 'e' and relname = 'parent'"
	bh.sql2result[historicalIcebergSQL] = newMrsForRestoreStringRows([]string{"relname", "rel_createsql"}, nil)
	bh.sql2result[currentIcebergSQL] = newMrsForRestoreStringRows([]string{"relname", "rel_createsql"}, nil)
	const sourceSQL = "select datname, dat_createsql, dat_type from mo_catalog.mo_database {MO_TS = 100} where datname = 'db1' and account_id = 0"
	const defaultsSQL = "select relname from mo_catalog.mo_tables {MO_TS = 100} where account_id = 0 and reldatabase = 'mo_catalog' and relname = 'mo_database_defaults'"
	bh.sql2result[sourceSQL] = newMrsForRestoreStringRows([]string{"datname", "dat_createsql", "dat_type"}, [][]interface{}{{dbName, "create database db1", ""}})
	bh.sql2result[defaultsSQL] = newMrsForSqlForShowDatabases(nil)
	bh.sql2result[masterSQL] = newMrsForRestoreStringRows(
		[]string{"db_name"},
		[][]interface{}{{dbName}},
	)

	oldNewBackgroundExec := NewBackgroundExec
	t.Cleanup(func() { NewBackgroundExec = oldNewBackgroundExec })
	NewBackgroundExec = func(_ context.Context, _ FeSession, _ ...*BackgroundExecOption) BackgroundExec {
		return bh
	}

	_, err := doRestoreSnapshot(context.Background(), ses, &tree.RestoreSnapShot{
		Level:        tree.RESTORELEVELTABLE,
		AccountName:  sysAccountName,
		DatabaseName: dbName,
		TableName:    tblName,
		SnapShotName: snapshotName,
	})
	require.EqualError(t, err, "not supported: can not restore table 'db1.parent' referenced by some foreign key constraint")
	require.Equal(t, []string{
		"begin;",
		catalog.SnapshotLifecycleGateSQL,
		catalog.ViewMetadataLifecycleGateSQL,
		snapshotSQL,
		historicalIcebergSQL,
		currentIcebergSQL,
		sourceSQL,
		defaultsSQL,
		masterSQL,
		"rollback;",
	}, bh.executedSQLs)
}

func TestBuildTableInfoListSQLEscapesLiterals(t *testing.T) {
	for _, tableName := range []string{"tbl'name", "a_b", "a%b", `child\fk`} {
		t.Run(tableName, func(t *testing.T) {
			sql := buildTableInfoListSQL("db'name", tableName, timestamp.Timestamp{}, uint32(sysAccountID))
			if !strings.Contains(sql, "reldatabase = 'db''name'") {
				t.Fatalf("database name was not escaped in SQL: %s", sql)
			}
			if !strings.Contains(sql, "relname = "+quoteSQLStringLiteral(tableName)) {
				t.Fatalf("table name was not matched exactly in SQL: %s", sql)
			}
			if strings.Contains(sql, "relname like "+quoteSQLStringLiteral(tableName)) {
				t.Fatalf("table name was treated as a LIKE pattern in SQL: %s", sql)
			}
			if !strings.Contains(sql, "relkind = 'temporary_table'") {
				t.Fatalf("temporary tables were not filtered by catalog marker: %s", sql)
			}
			if !strings.Contains(sql, "mo_is_legacy_temporary_table(coalesce(relkind, ''), coalesce(relname, ''), coalesce(reldatabase, ''), coalesce(rel_createsql, ''), coalesce(extra_info, ''))") {
				t.Fatalf("legacy temporary base tables were not filtered by CREATE SQL: %s", sql)
			}
			if !strings.Contains(sql, "coalesce(relkind, '') not in ('r', 'v', 'e', 'm', 's', 'cluster', 'partition', 'S') and regexp_like(relname, '^__mo_tmp_[0-9a-f]{32}_')") {
				t.Fatalf("legacy temporary derived objects were not filtered by exact physical name: %s", sql)
			}
			if strings.Contains(sql, "relname not like '__mo_tmp_%'") {
				t.Fatalf("temporary tables were filtered by the broad legal name prefix: %s", sql)
			}
		})
	}
}

func TestGetTableInfosFromTSSkipsStaleTableMetadata(t *testing.T) {
	ctx := context.WithValue(context.TODO(), defines.TenantIDKey{}, uint32(sysAccountID))
	bh := newBackgroundExecTest()

	const (
		dbName      = "acc_test02"
		snapshotTs  = int64(100)
		fromAccount = uint32(10)
		toAccount   = uint32(20)
	)

	bh.sql2result[buildTableInfoListSQL(dbName, "", timestamp.Timestamp{PhysicalTime: snapshotTs}, fromAccount)] =
		newMrsForRestoreStringRows([]string{"relname", "table_type", "relkind", "viewdef"}, [][]interface{}{
			{"base_t", "BASE TABLE", "r"},
			{"aff01", "BASE TABLE", "r"},
		})
	bh.sql2result[fmt.Sprintf("show create table `%s`.`base_t` {MO_TS = %d}", dbName, snapshotTs)] =
		newMrsForRestoreStringRows([]string{"Table", "Create Table"}, [][]interface{}{{"base_t", "create table base_t (id int)"}})
	bh.sql2result[fmt.Sprintf("show create table `%s`.`aff01` {MO_TS = %d}", dbName, snapshotTs)] =
		newMrsForRestoreStringRows([]string{"Table", "Create Table"}, nil)

	tableInfos, err := getTableInfosFromTS(ctx, "", bh, dbName, "", snapshotTs, fromAccount, toAccount)
	if err != nil {
		t.Fatal(err)
	}
	if len(tableInfos) != 1 {
		t.Fatalf("expected one restorable table, got %d", len(tableInfos))
	}
	if tableInfos[0].tblName != "base_t" {
		t.Fatalf("expected base_t, got %s", tableInfos[0].tblName)
	}
	if tableInfos[0].createSql != "create table base_t (id int)" {
		t.Fatalf("unexpected create sql: %s", tableInfos[0].createSql)
	}
}

func TestGetTableInfosFromTSReturnsCreateTableErrors(t *testing.T) {
	ctx := context.WithValue(context.TODO(), defines.TenantIDKey{}, uint32(sysAccountID))
	bh := newBackgroundExecTest()

	const (
		dbName      = "acc_test02"
		snapshotTs  = int64(100)
		fromAccount = uint32(10)
		toAccount   = uint32(20)
	)

	createTableSQL := fmt.Sprintf("show create table `%s`.`aff01` {MO_TS = %d}", dbName, snapshotTs)
	createTableErr := moerr.NewInternalError(ctx, "failed to read create table")
	bh.sql2result[buildTableInfoListSQL(dbName, "", timestamp.Timestamp{PhysicalTime: snapshotTs}, fromAccount)] =
		newMrsForRestoreStringRows([]string{"relname", "table_type", "relkind", "viewdef"}, [][]interface{}{
			{"aff01", "BASE TABLE", "r"},
		})
	bh.sql2err[createTableSQL] = createTableErr

	_, err := getTableInfosFromTS(ctx, "", bh, dbName, "", snapshotTs, fromAccount, toAccount)
	if err != createTableErr {
		t.Fatalf("expected create table error, got %v", err)
	}
}

func newMrsForRestoreStringRows(colNames []string, rows [][]interface{}) *MysqlResultSet {
	mrs := &MysqlResultSet{}
	for _, colName := range colNames {
		mrs.AddColumn(resultColumn(colName, defines.MYSQL_TYPE_VARCHAR))
	}
	for _, row := range rows {
		values := append([]interface{}(nil), row...)
		for len(values) < len(colNames) {
			values = append(values, "")
		}
		mrs.AddRow(values)
	}
	return mrs
}

func TestViewRestoreUsesPersistedParserSQLModeWithoutRewritingSQL(t *testing.T) {
	pipesAsConcat := "PIPES_AS_CONCAT"
	ansiQuotes := "ANSI_QUOTES"
	noBackslashEscapes := "NO_BACKSLASH_ESCAPES"

	tests := []struct {
		name     string
		sqlMode  *string
		create   string
		wantMode string
		want     string
		value    string
	}{
		{
			name:     "pipes as concat",
			sqlMode:  &pipesAsConcat,
			create:   "create view v_pipe as select 'a'||'b' as c",
			wantMode: pipesAsConcat,
			want:     "concat(",
		},
		{
			name:     "ansi quotes",
			sqlMode:  &ansiQuotes,
			create:   `create view v_ansi as select "a" as c from "t"`,
			wantMode: ansiQuotes,
			want:     "`a`",
		},
		{
			name:     "legacy view defaults to pipes as concat",
			create:   "create view v_legacy as select 'a'||'b' as c",
			wantMode: legacyViewParserSQLModeForRestore,
			want:     "concat(",
		},
		{
			name:     "no backslash escapes",
			sqlMode:  &noBackslashEscapes,
			create:   `create view v_backslash as select 'a\b' as c`,
			wantMode: noBackslashEscapes,
			want:     `a\\b`,
			value:    `a\b`,
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			viewDef, err := json.Marshal(plan.ViewData{Stmt: test.create, SQLMode: test.sqlMode})
			require.NoError(t, err)

			tblInfo := &tableInfo{viewDef: string(viewDef), createSql: test.create}
			parserSQLMode, err := viewParserSQLModeForRestore(tblInfo.viewDef)
			require.NoError(t, err)
			require.Equal(t, test.wantMode, parserSQLMode)

			stmts, err := parseViewCreateSQLForRestore(context.Background(), tblInfo, 1)
			require.NoError(t, err)
			canonical := tree.StringWithOpts(stmts[0], dialect.MYSQL, tree.WithSingleQuoteString(), tree.WithQuoteIdentifier())
			require.Contains(t, strings.ToLower(canonical), test.want)
			if test.value != "" {
				viewStmt, ok := stmts[0].(*tree.CreateView)
				require.True(t, ok)
				selectClause, ok := viewStmt.AsSource.Select.(*tree.SelectClause)
				require.True(t, ok)
				value, ok := selectClause.Exprs[0].Expr.(*tree.NumVal)
				require.True(t, ok)
				require.Equal(t, test.value, value.String())
			}
			freeStatements(stmts)

			bh := newBackgroundExecTest()
			require.NoError(t, executeViewCreateSQLForRestore(context.Background(), bh, tblInfo))
			require.Equal(t, test.create, bh.currentSql)
			require.Equal(t, test.wantMode, bh.parserSQLMode)
		})
	}
}

func restoreTestExecutedSQLContains(bh *backgroundExecTest, needle string) bool {
	for _, sql := range bh.executedSQLs {
		if strings.Contains(sql, needle) {
			return true
		}
	}
	return false
}

func TestRestoreRejectsPersistedViewFromNewerProtocol(t *testing.T) {
	const serviceID = "snapshot-persisted-view-protocol"
	runtime.SetupServiceBasedRuntime(serviceID, runtime.DefaultRuntime())
	rt := runtime.ServiceRuntime(serviceID)
	old, exists := rt.GetGlobalVariables(runtime.MOProtocolVersion)
	t.Cleanup(func() {
		if exists {
			rt.SetGlobalVariables(runtime.MOProtocolVersion, old)
		} else {
			rt.SetGlobalVariables(runtime.MOProtocolVersion, defines.MORPCLatestVersion)
		}
	})

	viewDef, err := json.Marshal(plan.ViewData{
		Stmt:                    "create view v as select 1",
		RequiredProtocolVersion: func() *int64 { v := defines.MORPCVersion72; return &v }(),
	})
	require.NoError(t, err)
	b := &restoreServiceBackgroundExec{service: serviceID}
	tblInfo := &tableInfo{viewDef: string(viewDef), createSql: "create view v as select 1"}

	rt.SetGlobalVariables(runtime.MOProtocolVersion, defines.MORPCVersion71)
	require.ErrorContains(t,
		requirePersistedViewProtocolForRestore(context.Background(), b, tblInfo),
		"protocol version 72")
	rt.SetGlobalVariables(runtime.MOProtocolVersion, defines.MORPCVersion72)
	require.NoError(t, requirePersistedViewProtocolForRestore(context.Background(), b, tblInfo))
}

func TestRestoreSQLQuotesEmbeddedBackticks(t *testing.T) {
	const (
		dbName       = "db`name"
		tableName    = "table`name"
		viewName     = "view`name"
		snapshotName = "snapshot'name"
	)
	qualifiedName := "`db``name`.`table``name`"

	require.Equal(t, "show create table "+qualifiedName, showCreateTableSQL(dbName, tableName))
	require.Equal(t, "use `db``name`", useDatabaseSQL(dbName))
	require.Equal(t, "CREATE DATABASE IF NOT EXISTS `db``name`", createDatabaseIfNotExistsSQL(dbName))
	require.Equal(t, "drop database if exists `db``name`", dropDatabaseIfExistsSQL(dbName))
	require.Equal(t, "drop table if exists "+qualifiedName, dropTableIfExistsSQL(dbName, tableName))
	require.Equal(t, "drop view if exists `view``name`", dropViewIfExistsSQL(viewName))
	require.Equal(t,
		"create table "+qualifiedName+" clone "+qualifiedName+" {MO_TS = 123 }",
		restoreTableDataByTsSQL(dbName, tableName, 123))
	require.Equal(t,
		"create table "+qualifiedName+" clone "+qualifiedName+" {SNAPSHOT = 'snapshot\\'name'}",
		restoreTableDataByNameSQL(dbName, tableName, snapshotName))
}

func TestRecreateUserDefinedFunctionCatalogPreservesCurrentSchema(t *testing.T) {
	const (
		sourceAccount = uint32(10)
		targetAccount = uint32(20)
		snapshotName  = "udf_snapshot"
		snapshotTS    = int64(123)
	)
	historicalCreateSQL := "create table mo_catalog.mo_user_defined_function (function_id int auto_increment, name varchar(100), args json, sql_mode varchar(1024))"
	udfTable := &tableInfo{
		dbName:    moCatalog,
		tblName:   "mo_user_defined_function",
		createSql: historicalCreateSQL,
	}
	modeQuery := func(snapshot string) string {
		return "select attname from mo_catalog.mo_columns" + snapshot + " where account_id = 10 and att_database = 'mo_catalog' and att_relname = 'mo_user_defined_function' and attname = 'sql_mode' limit 2"
	}
	newExec := func(snapshot string) *backgroundExecTest {
		bh := newBackgroundExecTest()
		bh.sql2result[modeQuery(snapshot)] = newMrsForSqlForShowDatabases([][]interface{}{{"sql_mode"}})
		return bh
	}
	currentUDFTable := &tableInfo{
		dbName:    moCatalog,
		tblName:   "mo_user_defined_function",
		createSql: MoCatalogMoUserDefinedFunctionDDL,
	}

	t.Run("current schema preserves revision head", func(t *testing.T) {
		bh := newExec(" {MO_TS = 123}")
		ctx := defines.AttachAccountId(t.Context(), sourceAccount)
		require.NoError(t, recreateTable(ctx, "", bh, snapshotName, currentUDFTable, sourceAccount, snapshotTS, false))
		require.Contains(t, bh.executedSQLs[len(bh.executedSQLs)-1],
			" select "+userDefinedFunctionCatalogSourceColumns+" from ")
	})

	t.Run("same account timestamp snapshot", func(t *testing.T) {
		bh := newExec(" {MO_TS = 123}")
		ctx := defines.AttachAccountId(t.Context(), sourceAccount)
		require.NoError(t, recreateTable(ctx, "", bh, snapshotName, udfTable, sourceAccount, snapshotTS, false))
		require.Equal(t, []string{
			modeQuery(" {MO_TS = 123}"),
			dropTableIfExistsSQL(moCatalog, udfTable.tblName),
			MoCatalogMoUserDefinedFunctionDDL,
			"insert into `mo_catalog`.`mo_user_defined_function` (" + userDefinedFunctionCatalogColumns +
				") select " + userDefinedFunctionCatalogLegacySourceColumns +
				" from `mo_catalog`.`mo_user_defined_function` {MO_TS = 123}",
		}, bh.executedSQLs)
		require.NotContains(t, strings.Join(bh.executedSQLs, "\n"), historicalCreateSQL)
	})

	t.Run("cross account named snapshot", func(t *testing.T) {
		bh := newExec(" {SNAPSHOT = 'udf_snapshot'}")
		ctx := defines.AttachAccountId(t.Context(), sourceAccount)
		require.NoError(t, recreateTable(ctx, "", bh, snapshotName, udfTable, targetAccount, snapshotTS, false))
		require.Equal(t,
			"insert into `mo_catalog`.`mo_user_defined_function` ("+userDefinedFunctionCatalogColumns+
				") select "+userDefinedFunctionCatalogLegacySourceColumns+
				" from `mo_catalog`.`mo_user_defined_function` {SNAPSHOT = 'udf_snapshot'}",
			bh.executedSQLs[len(bh.executedSQLs)-1],
		)
		require.NotContains(t, strings.Join(bh.executedSQLs, "\n"), historicalCreateSQL)
	})

	t.Run("cross account timestamp restore", func(t *testing.T) {
		bh := newExec(" {MO_TS = 123}")
		require.NoError(t, recreateTableFromTS(
			t.Context(), "", bh, udfTable, snapshotTS, sourceAccount, targetAccount,
		))
		require.Equal(t,
			"insert into `mo_catalog`.`mo_user_defined_function` ("+userDefinedFunctionCatalogColumns+
				") select "+userDefinedFunctionCatalogLegacySourceColumns+
				" from `mo_catalog`.`mo_user_defined_function` {MO_TS = 123}",
			bh.executedSQLs[len(bh.executedSQLs)-1],
		)
		require.NotContains(t, strings.Join(bh.executedSQLs, "\n"), historicalCreateSQL)
	})

	t.Run("point in time recovery", func(t *testing.T) {
		bh := newExec(" {MO_TS = 123}")
		ctx := defines.AttachAccountId(t.Context(), sourceAccount)
		require.NoError(t, reCreateTableWithPitr(ctx, "", bh, "udf_pitr", snapshotTS, udfTable, false))
		require.Equal(t,
			"insert into `mo_catalog`.`mo_user_defined_function` ("+userDefinedFunctionCatalogColumns+
				") select "+userDefinedFunctionCatalogLegacySourceColumns+
				" from `mo_catalog`.`mo_user_defined_function` {MO_TS = 123}",
			bh.executedSQLs[len(bh.executedSQLs)-1],
		)
		require.NotContains(t, strings.Join(bh.executedSQLs, "\n"), historicalCreateSQL)
	})
	for _, tc := range []struct {
		name, ddl string
		mode      bool
		full      bool
	}{
		{name: "current descriptors without sql_mode", ddl: MoCatalogMoUserDefinedFunctionDDL, full: true},
		{name: "revision heads with sql_mode", ddl: "create table mo_catalog.mo_user_defined_function(function_id int, active_revision bigint, namespace_version bigint, sql_mode varchar(1024))", mode: true},
		{name: "revision heads without sql_mode", ddl: "create table mo_catalog.mo_user_defined_function(function_id int, active_revision bigint, namespace_version bigint)"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			bh := newExec(" {MO_TS = 123}")
			if !tc.mode {
				bh.sql2result[modeQuery(" {MO_TS = 123}")] = newMrsForSqlForShowDatabases(nil)
			}
			table := &tableInfo{dbName: moCatalog, tblName: "mo_user_defined_function", createSql: tc.ddl}
			require.NoError(t, recreateTable(defines.AttachAccountId(t.Context(), sourceAccount), "", bh, snapshotName, table, sourceAccount, snapshotTS, false))
			sql := bh.executedSQLs[len(bh.executedSQLs)-1]
			projection := strings.SplitN(sql, ") select ", 2)[1]
			require.True(t, strings.HasPrefix(projection, "function_id, active_revision, namespace_version, name"))
			if tc.full {
				require.Contains(t, projection, "canonical_input_descriptor, return_descriptor, signature_key_schema_version, signature_fingerprint")
			} else {
				require.Contains(t, projection, "'', '', 0, ''")
			}
			if tc.mode {
				require.Contains(t, projection, "database_collation, sql_mode from")
			} else {
				require.Contains(t, projection, "database_collation, 'PIPES_AS_CONCAT' from")
			}
		})
	}

	t.Run("legacy snapshot uses released default", func(t *testing.T) {
		bh := newExec(" {MO_TS = 123}")
		bh.sql2result[modeQuery(" {MO_TS = 123}")] = newMrsForSqlForShowDatabases(nil)
		ctx := defines.AttachAccountId(t.Context(), sourceAccount)
		require.NoError(t, recreateTable(ctx, "", bh, snapshotName, udfTable, sourceAccount, snapshotTS, false))
		copySQL := bh.executedSQLs[len(bh.executedSQLs)-1]
		require.Contains(t, copySQL, "database_collation, 'PIPES_AS_CONCAT' from")
		require.Equal(t, sourceAccount, bh.executionAccountIDs[0], "inspect the source account")
	})
	t.Run("source metadata error precedes mutation", func(t *testing.T) {
		bh := newExec(" {MO_TS = 123}")
		wantErr := errors.New("historical metadata unavailable")
		bh.sql2err[modeQuery(" {MO_TS = 123}")] = wantErr
		ctx := defines.AttachAccountId(t.Context(), sourceAccount)
		require.ErrorIs(t, recreateTable(ctx, "", bh, snapshotName, udfTable, sourceAccount, snapshotTS, false), wantErr)
		require.Equal(t, []string{modeQuery(" {MO_TS = 123}")}, bh.executedSQLs)
	})
	t.Run("legacy procedure uses current schema", func(t *testing.T) {
		bh := newBackgroundExecTest()
		query := "select attname from mo_catalog.mo_columns {MO_TS = 123} where account_id = 10 and att_database = 'mo_catalog' and att_relname = 'mo_stored_procedure' and attname = 'sql_mode' limit 2"
		bh.sql2result[query] = newMrsForSqlForShowDatabases(nil)
		ctx := defines.AttachAccountId(t.Context(), sourceAccount)
		table := &tableInfo{dbName: moCatalog, tblName: "mo_stored_procedure"}
		require.NoError(t, recreateTable(ctx, "", bh, snapshotName, table, sourceAccount, snapshotTS, false))
		require.Equal(t, MoCatalogMoStoredProcedureDDL, bh.executedSQLs[2])
		require.Contains(t, bh.executedSQLs[3], "lang, body, 'PIPES_AS_CONCAT', db")
		require.Equal(t, sourceAccount, bh.executionAccountIDs[0])
	})
}

func TestRecreatePythonFunctionRevisionCatalogPreservesCurrentSchema(t *testing.T) {
	const (
		sourceAccount = uint32(10)
		targetAccount = uint32(20)
		snapshotName  = "python_revision_snapshot"
		snapshotTS    = int64(123)
	)
	legacyCreateSQL := "create table mo_catalog.mo_function_revisions (function_id bigint, revision bigint, name varchar(100), body text)"
	legacyTable := &tableInfo{
		dbName:    moCatalog,
		tblName:   "mo_function_revisions",
		createSql: legacyCreateSQL,
	}
	currentTable := &tableInfo{
		dbName:    moCatalog,
		tblName:   "mo_function_revisions",
		createSql: MoCatalogMoFunctionRevisionDDL,
	}
	copySQL := func(sourceSnapshot string) string {
		return "insert into `mo_catalog`.`mo_function_revisions` (" + functionRevisionCatalogColumns +
			") select " + functionRevisionCatalogColumns +
			" from `mo_catalog`.`mo_function_revisions`" + sourceSnapshot
	}
	validationSQL := fmt.Sprintf(
		"select %s from %s order by function_id, revision limit 128;",
		functionRevisionCatalogColumns,
		"mo_catalog.mo_function_revisions",
	)

	t.Run("same account current revision schema", func(t *testing.T) {
		bh := newBackgroundExecTest()
		bh.sql2result[validationSQL] = &MysqlResultSet{}
		ctx := defines.AttachAccountId(t.Context(), sourceAccount)
		require.NoError(t, recreateTable(ctx, "", bh, snapshotName, currentTable, sourceAccount, snapshotTS, false))
		require.Equal(t, []string{
			dropTableIfExistsSQL(moCatalog, currentTable.tblName),
			MoCatalogMoFunctionRevisionDDL,
			copySQL(" {MO_TS = 123}"),
			validationSQL,
		}, bh.executedSQLs)
	})

	t.Run("legacy revision rows are not copied", func(t *testing.T) {
		bh := newBackgroundExecTest()
		ctx := defines.AttachAccountId(t.Context(), sourceAccount)
		require.NoError(t, recreateTable(ctx, "", bh, snapshotName, legacyTable, sourceAccount, snapshotTS, false))
		require.Equal(t, []string{
			dropTableIfExistsSQL(moCatalog, legacyTable.tblName),
			MoCatalogMoFunctionRevisionDDL,
		}, bh.executedSQLs)
		require.NotContains(t, strings.Join(bh.executedSQLs, "\n"), legacyCreateSQL)
	})

	t.Run("cross account named snapshot", func(t *testing.T) {
		bh := newBackgroundExecTest()
		bh.sql2result[validationSQL] = &MysqlResultSet{}
		ctx := defines.AttachAccountId(t.Context(), sourceAccount)
		require.NoError(t, recreateTable(ctx, "", bh, snapshotName, currentTable, targetAccount, snapshotTS, false))
		require.Equal(t, []string{
			dropTableIfExistsSQL(moCatalog, currentTable.tblName),
			MoCatalogMoFunctionRevisionDDL,
			copySQL(" {SNAPSHOT = 'python_revision_snapshot'}"),
			validationSQL,
		}, bh.executedSQLs)
	})

	t.Run("cross account timestamp restore", func(t *testing.T) {
		bh := newBackgroundExecTest()
		bh.sql2result[validationSQL] = &MysqlResultSet{}
		require.NoError(t, recreateTableFromTS(
			t.Context(), "", bh, currentTable, snapshotTS, sourceAccount, targetAccount,
		))
		require.Equal(t, []string{
			dropTableIfExistsSQL(moCatalog, currentTable.tblName),
			MoCatalogMoFunctionRevisionDDL,
			copySQL(" {MO_TS = 123}"),
			validationSQL,
		}, bh.executedSQLs)
	})

	t.Run("point in time recovery", func(t *testing.T) {
		bh := newBackgroundExecTest()
		bh.sql2result[validationSQL] = &MysqlResultSet{}
		ctx := defines.AttachAccountId(t.Context(), sourceAccount)
		require.NoError(t, reCreateTableWithPitr(ctx, "", bh, "python_revision_pitr", snapshotTS, currentTable, false))
		require.Equal(t, []string{
			dropTableIfExistsSQL(moCatalog, currentTable.tblName),
			MoCatalogMoFunctionRevisionDDL,
			copySQL(" {MO_TS = 123}"),
			validationSQL,
		}, bh.executedSQLs)
	})
}

func Test_fkTablesTopoSortWithTS(t *testing.T) {
	convey.Convey("fkTablesTopoSortWithTS ", t, func() {

		ses := newTestSession(t)
		defer ses.Close()

		bh, bhStub := stubBackgroundExec()
		defer bhStub.Reset()

		pu := config.NewParameterUnit(&config.FrontendParameters{}, nil, nil, nil)
		pu.SV.SetDefaultValues()
		setPu("", pu)
		ctx := context.WithValue(context.TODO(), config.ParameterUnitKey, pu)
		rm, _ := NewRoutineManager(ctx, "")
		ses.rm = rm

		tenant := GetBackgroundTenant()
		ses.SetTenantInfo(tenant)

		ctx = context.WithValue(ctx, defines.TenantIDKey{}, uint32(sysAccountID))

		_, err := fkTablesTopoSortWithTS(ctx, bh, "", "", 0, 0, 0, nil)
		convey.So(err, convey.ShouldNotBeNil)

		sql := "select db_name, table_name, refer_db_name, refer_table_name from mo_catalog.mo_foreign_keys"
		mrs := newMrsForPitrRecord([][]interface{}{})
		bh.sql2result[sql] = mrs

		_, err = fkTablesTopoSortWithTS(ctx, bh, "", "", 0, 0, 0, nil)
		convey.So(err, convey.ShouldBeNil)

		sql = "select db_name, table_name, refer_db_name, refer_table_name from mo_catalog.mo_foreign_keys"
		mrs = newMrsForPitrRecord([][]interface{}{{"db1", "table1", "db2", "table2"}})
		bh.sql2result[sql] = mrs
		_, err = fkTablesTopoSortWithTS(ctx, bh, "", "", 0, 0, 0, nil)
		convey.So(err, convey.ShouldBeNil)
	})
}

func Test_getFkDepsWithTS(t *testing.T) {
	convey.Convey("getFkDepsWithTS ", t, func() {

		ses := newTestSession(t)
		defer ses.Close()

		bh, bhStub := stubBackgroundExec()
		defer bhStub.Reset()

		pu := config.NewParameterUnit(&config.FrontendParameters{}, nil, nil, nil)
		pu.SV.SetDefaultValues()
		setPu("", pu)
		ctx := context.WithValue(context.TODO(), config.ParameterUnitKey, pu)
		rm, _ := NewRoutineManager(ctx, "")
		ses.rm = rm

		tenant := GetBackgroundTenant()
		ses.SetTenantInfo(tenant)

		ctx = context.WithValue(ctx, defines.TenantIDKey{}, uint32(sysAccountID))

		_, err := getFkDepsWithTS(ctx, bh, "", "", 0, 0, 0)
		convey.So(err, convey.ShouldNotBeNil)

		sql := "select db_name, table_name, refer_db_name, refer_table_name from mo_catalog.mo_foreign_keys"
		mrs := newMrsForPitrRecord([][]interface{}{})
		bh.sql2result[sql] = mrs

		_, err = getFkDepsWithTS(ctx, bh, "", "", 0, 0, 0)
		convey.So(err, convey.ShouldBeNil)

		sql = "select db_name, table_name, refer_db_name, refer_table_name from mo_catalog.mo_foreign_keys"
		mrs = newMrsForPitrRecord([][]interface{}{{"db1", "table1", "db2", "table2"}})
		bh.sql2result[sql] = mrs

		_, err = getFkDepsWithTS(ctx, bh, "", "", 0, 0, 0)
		convey.So(err, convey.ShouldBeNil)

		sql = "select db_name, table_name, refer_db_name, refer_table_name from mo_catalog.mo_foreign_keys"
		mrs = newMrsForPitrRecord([][]interface{}{{types.Day_Hour, "table1", "db2", "table2"}})
		bh.sql2result[sql] = mrs

		_, err = getFkDepsWithTS(ctx, bh, "", "", 0, 0, 0)
		convey.So(err, convey.ShouldNotBeNil)

		sql = "select db_name, table_name, refer_db_name, refer_table_name from mo_catalog.mo_foreign_keys"
		mrs = newMrsForPitrRecord([][]interface{}{{"db1", types.Day_Hour, "db2", "table2"}})
		bh.sql2result[sql] = mrs

		_, err = getFkDepsWithTS(ctx, bh, "", "", 0, 0, 0)
		convey.So(err, convey.ShouldNotBeNil)

		sql = "select db_name, table_name, refer_db_name, refer_table_name from mo_catalog.mo_foreign_keys"
		mrs = newMrsForPitrRecord([][]interface{}{{"db1", "table1", types.Day_Hour, "table2"}})
		bh.sql2result[sql] = mrs

		_, err = getFkDepsWithTS(ctx, bh, "", "", 0, 0, 0)
		convey.So(err, convey.ShouldNotBeNil)

		sql = "select db_name, table_name, refer_db_name, refer_table_name from mo_catalog.mo_foreign_keys"
		mrs = newMrsForPitrRecord([][]interface{}{{"db1", "table1", "db2", types.Day_Hour}})
		bh.sql2result[sql] = mrs

		_, err = getFkDepsWithTS(ctx, bh, "", "", 0, 0, 0)
		convey.So(err, convey.ShouldNotBeNil)
	})
}

func Test_restoreAccountUsingClusterSnapshotToNew(t *testing.T) {
	convey.Convey("restoreAccountUsingClusterSnapshotToNew ", t, func() {

		ses := newTestSession(t)
		defer ses.Close()

		bh, bhStub := stubBackgroundExec()
		defer bhStub.Reset()

		pu := config.NewParameterUnit(&config.FrontendParameters{}, nil, nil, nil)
		pu.SV.SetDefaultValues()
		setPu("", pu)
		ctx := context.WithValue(context.TODO(), config.ParameterUnitKey, pu)
		rm, _ := NewRoutineManager(ctx, "")
		ses.rm = rm

		tenant := GetBackgroundTenant()
		ses.SetTenantInfo(tenant)

		ctx = context.WithValue(ctx, defines.TenantIDKey{}, uint32(sysAccountID))

		err := restoreAccountUsingClusterSnapshotToNew(ctx, ses, bh, "sp01", 0, accountRecord{accountName: "sys", accountId: 0}, 0, nil, false)
		convey.So(err, convey.ShouldNotBeNil)

		sql := "select db_name, table_name, refer_db_name, refer_table_name from mo_catalog.mo_foreign_keys"
		mrs := newMrsForPitrRecord([][]interface{}{{"db1", "table1", "db2", "table2"}})
		bh.sql2result[sql] = mrs

		err = restoreAccountUsingClusterSnapshotToNew(ctx, ses, bh, "sp01", 0, accountRecord{accountName: "sys", accountId: 0}, 0, nil, false)
		convey.So(err, convey.ShouldNotBeNil)
	})
}

func Test_dropExistsAccount_InRestoreTransaction(t *testing.T) {
	convey.Convey("dropExistsAccount should not create new transaction during restore", t, func() {

		ses := newTestSession(t)
		defer ses.Close()

		bh := newBackgroundExecTest()

		pu := config.NewParameterUnit(&config.FrontendParameters{}, nil, nil, nil)
		pu.SV.SetDefaultValues()
		setPu("", pu)
		ctx := context.WithValue(context.TODO(), config.ParameterUnitKey, pu)
		rm, _ := NewRoutineManager(ctx, "")
		ses.rm = rm

		tenant := GetBackgroundTenant()
		ses.SetTenantInfo(tenant)

		ctx = context.WithValue(ctx, defines.TenantIDKey{}, uint32(sysAccountID))

		// Setup SQL results for dropExistsAccount
		// Note: No "begin;" should be executed since we're in restore transaction
		bh.sql2result["commit;"] = nil
		bh.sql2result["rollback;"] = nil

		// Setup SQL results for doDropAccount (called by dropExistsAccount)
		sql, _ := getSqlForCheckTenant(ctx, "test_acc")
		mrs := newMrsForGetAllAccounts([][]interface{}{
			{uint64(1), "test_acc", "open", uint64(1), nil},
		})
		bh.sql2result[sql] = mrs

		sql, _ = getSqlForDeleteAccountFromMoAccount(context.TODO(), "test_acc")
		bh.sql2result[sql] = nil

		for _, sql = range getSqlForDropAccount() {
			bh.sql2result[sql] = nil
		}

		bh.sql2result["show databases;"] = newMrsForSqlForShowDatabases([][]interface{}{})

		bh.sql2result["show tables from mo_catalog;"] = newMrsForShowTables([][]interface{}{})
		registerEmptyBranchMetadataResult(bh.sql2result)

		sql = fmt.Sprintf(getPubInfoSql, 1) + " order by update_time desc, created_time desc"
		bh.sql2result[sql] = newMrsForSqlForGetPubs([][]interface{}{})

		sql = "select 1 from mo_catalog.mo_columns where account_id = 0 and att_database = 'mo_catalog' and att_relname = 'mo_subs' and attname = 'sub_account_name'"
		bh.sql2result[sql] = newMrsForSqlForGetSubs([][]interface{}{{1}})

		sql = getSubsSql + " and sub_account_id = 1"
		bh.sql2result[sql] = newMrsForSqlForGetSubs([][]interface{}{})

		// Call dropExistsAccount (used in restoreToCluster)
		account := accountRecord{
			accountName: "test_acc",
			accountId:   1,
		}
		err := dropExistsAccount(ctx, ses, bh, "test_snapshot", account)

		convey.So(err, convey.ShouldBeNil)
		// Verify that "begin;" was NOT executed (restore scenario)
		// dropExistsAccount should not create new transaction during restore
		convey.So(bh.hasExecuted("begin;"), convey.ShouldBeFalse)
	})
}

// newMrsForSnapshotRecord creates a MysqlResultSet for full snapshot record query (select * from mo_snapshots)
// columns: snapshot_id, sname, ts, level, account_name, database_name, table_name, obj_id
func newMrsForSnapshotRecord(snapshotId, snapshotName string, ts int64, level, accountName, databaseName, tableName string, objId uint64) *MysqlResultSet {
	mrs := &MysqlResultSet{}

	mrs.AddColumn(resultColumn("snapshot_id", defines.MYSQL_TYPE_VARCHAR))

	mrs.AddColumn(resultColumn("sname", defines.MYSQL_TYPE_VARCHAR))

	mrs.AddColumn(resultColumn("ts", defines.MYSQL_TYPE_LONGLONG))

	mrs.AddColumn(resultColumn("level", defines.MYSQL_TYPE_VARCHAR))

	mrs.AddColumn(resultColumn("account_name", defines.MYSQL_TYPE_VARCHAR))

	mrs.AddColumn(resultColumn("database_name", defines.MYSQL_TYPE_VARCHAR))

	mrs.AddColumn(resultColumn("table_name", defines.MYSQL_TYPE_VARCHAR))

	mrs.AddColumn(resultColumn("obj_id", defines.MYSQL_TYPE_LONGLONG))

	mrs.AddRow([]interface{}{snapshotId, snapshotName, ts, level, accountName, databaseName, tableName, objId})

	return mrs
}

// newMrsForDatabaseNames creates a MysqlResultSet for database names query
func newMrsForDatabaseNames(dbNames []string) *MysqlResultSet {
	mrs := &MysqlResultSet{}

	mrs.AddColumn(resultColumn("datname", defines.MYSQL_TYPE_VARCHAR))

	for _, dbName := range dbNames {
		mrs.AddRow([]interface{}{dbName})
	}

	return mrs
}

// newMrsForPublicationInfo creates a MysqlResultSet for publication info query
func newMrsForPublicationInfo(accountID uint64, accountName, pubName, dbName string, dbID uint64, tableList, accountList string) *MysqlResultSet {
	mrs := &MysqlResultSet{}

	mrs.AddColumn(resultColumn("account_id", defines.MYSQL_TYPE_LONGLONG))

	mrs.AddColumn(resultColumn("account_name", defines.MYSQL_TYPE_VARCHAR))

	mrs.AddColumn(resultColumn("pub_name", defines.MYSQL_TYPE_VARCHAR))

	mrs.AddColumn(resultColumn("database_name", defines.MYSQL_TYPE_VARCHAR))

	mrs.AddColumn(resultColumn("database_id", defines.MYSQL_TYPE_LONGLONG))

	mrs.AddColumn(resultColumn("table_list", defines.MYSQL_TYPE_VARCHAR))

	mrs.AddColumn(resultColumn("account_list", defines.MYSQL_TYPE_VARCHAR))

	mrs.AddRow([]interface{}{accountID, accountName, pubName, dbName, dbID, tableList, accountList})

	return mrs
}

// newMrsEmpty creates an empty MysqlResultSet
func newMrsEmpty() *MysqlResultSet {
	return &MysqlResultSet{}
}

func Test_handleGetSnapshotTs(t *testing.T) {
	convey.Convey("handleGetSnapshotTs success case", t, func() {

		ses := newTestSession(t)
		defer ses.Close()

		bh, bhStub := stubBackgroundExec()
		defer bhStub.Reset()

		pu := config.NewParameterUnit(&config.FrontendParameters{}, nil, nil, nil)
		pu.SV.SetDefaultValues()
		setPu("", pu)
		ctx := context.WithValue(context.TODO(), config.ParameterUnitKey, pu)
		rm, _ := NewRoutineManager(ctx, "")
		ses.rm = rm

		tenant := &TenantInfo{
			Tenant:        "test_tenant",
			User:          rootName,
			DefaultRole:   moAdminRoleName,
			TenantID:      1,
			UserID:        rootID,
			DefaultRoleID: moAdminRoleID,
		}
		ses.SetTenantInfo(tenant)
		ses.mrs = &MysqlResultSet{}

		ctx = context.WithValue(ctx, defines.TenantIDKey{}, uint32(1))

		// Setup mock result for publication info query (permission check)
		// account_list contains "test_tenant" so permission check should pass
		pubQuerySQL := fmt.Sprintf(`SELECT account_id, account_name, pub_name, database_name, database_id, table_list, account_list 
			FROM mo_catalog.mo_pubs 
			WHERE account_name = '%s' AND pub_name = '%s'`, "pub_account", "test_pub")
		bh.sql2result[pubQuerySQL] = newMrsForPublicationInfo(
			uint64(100), "pub_account", "test_pub", "test_db", uint64(1), "*", "test_tenant,all",
		)

		// Setup mock result for snapshot record query (select * from mo_snapshots)
		snapshotRecordSQL := fmt.Sprintf("select * from mo_catalog.mo_snapshots where sname = '%s'", "test_snapshot")
		bh.sql2result[snapshotRecordSQL] = newMrsForSnapshotRecord(
			"snap-001", "test_snapshot", int64(1234567890), "account", "", "", "", uint64(1),
		)

		ic := &InternalCmdGetSnapshotTs{
			snapshotName:    "test_snapshot",
			accountName:     "pub_account",
			publicationName: "test_pub",
		}

		execCtx := &ExecCtx{
			reqCtx: ctx,
			ses:    ses,
		}

		err := handleGetSnapshotTs(ses, execCtx, ic)
		convey.So(err, convey.ShouldBeNil)

		// Verify result set contains the snapshot ts
		mrs := ses.GetMysqlResultSet()
		convey.So(mrs.GetColumnCount(), convey.ShouldEqual, 1)
		convey.So(mrs.GetRowCount(), convey.ShouldEqual, 1)
	})

	convey.Convey("handleGetSnapshotTs snapshot not found", t, func() {

		ses := newTestSession(t)
		defer ses.Close()

		bh, bhStub := stubBackgroundExec()
		defer bhStub.Reset()

		pu := config.NewParameterUnit(&config.FrontendParameters{}, nil, nil, nil)
		pu.SV.SetDefaultValues()
		setPu("", pu)
		ctx := context.WithValue(context.TODO(), config.ParameterUnitKey, pu)
		rm, _ := NewRoutineManager(ctx, "")
		ses.rm = rm

		tenant := &TenantInfo{
			Tenant:        "test_tenant",
			User:          rootName,
			DefaultRole:   moAdminRoleName,
			TenantID:      1,
			UserID:        rootID,
			DefaultRoleID: moAdminRoleID,
		}
		ses.SetTenantInfo(tenant)
		ses.mrs = &MysqlResultSet{}

		ctx = context.WithValue(ctx, defines.TenantIDKey{}, uint32(1))

		// Setup mock result for publication info query
		pubQuerySQL := fmt.Sprintf(`SELECT account_id, account_name, pub_name, database_name, database_id, table_list, account_list 
			FROM mo_catalog.mo_pubs 
			WHERE account_name = '%s' AND pub_name = '%s'`, "pub_account", "test_pub")
		bh.sql2result[pubQuerySQL] = newMrsForPublicationInfo(
			uint64(100), "pub_account", "test_pub", "test_db", uint64(1), "*", "test_tenant,all",
		)

		// Setup mock result for snapshot record query - empty result (snapshot not found)
		snapshotRecordSQL := fmt.Sprintf("select * from mo_catalog.mo_snapshots where sname = '%s'", "nonexistent_snapshot")
		bh.sql2result[snapshotRecordSQL] = newMrsEmpty()

		ic := &InternalCmdGetSnapshotTs{
			snapshotName:    "nonexistent_snapshot",
			accountName:     "pub_account",
			publicationName: "test_pub",
		}

		execCtx := &ExecCtx{
			reqCtx: ctx,
			ses:    ses,
		}

		err := handleGetSnapshotTs(ses, execCtx, ic)
		convey.So(err, convey.ShouldNotBeNil)
		convey.So(err.Error(), convey.ShouldContainSubstring, "find 0 snapshot records")
	})

	convey.Convey("handleGetSnapshotTs publication permission denied", t, func() {

		ses := newTestSession(t)
		defer ses.Close()

		bh, bhStub := stubBackgroundExec()
		defer bhStub.Reset()

		pu := config.NewParameterUnit(&config.FrontendParameters{}, nil, nil, nil)
		pu.SV.SetDefaultValues()
		setPu("", pu)
		ctx := context.WithValue(context.TODO(), config.ParameterUnitKey, pu)
		rm, _ := NewRoutineManager(ctx, "")
		ses.rm = rm

		tenant := &TenantInfo{
			Tenant:        "unauthorized_tenant",
			User:          rootName,
			DefaultRole:   moAdminRoleName,
			TenantID:      1,
			UserID:        rootID,
			DefaultRoleID: moAdminRoleID,
		}
		ses.SetTenantInfo(tenant)
		ses.mrs = &MysqlResultSet{}

		ctx = context.WithValue(ctx, defines.TenantIDKey{}, uint32(1))

		// Setup mock result for publication info query
		// account_list does NOT contain "unauthorized_tenant" so permission check should fail
		pubQuerySQL := fmt.Sprintf(`SELECT account_id, account_name, pub_name, database_name, database_id, table_list, account_list 
			FROM mo_catalog.mo_pubs 
			WHERE account_name = '%s' AND pub_name = '%s'`, "pub_account", "test_pub")
		bh.sql2result[pubQuerySQL] = newMrsForPublicationInfo(
			uint64(100), "pub_account", "test_pub", "test_db", uint64(1), "*", "other_tenant",
		)

		ic := &InternalCmdGetSnapshotTs{
			snapshotName:    "test_snapshot",
			accountName:     "pub_account",
			publicationName: "test_pub",
		}

		execCtx := &ExecCtx{
			reqCtx: ctx,
			ses:    ses,
		}

		err := handleGetSnapshotTs(ses, execCtx, ic)
		convey.So(err, convey.ShouldNotBeNil)
		convey.So(err.Error(), convey.ShouldContainSubstring, "does not have permission")
	})

	convey.Convey("handleGetSnapshotTs publication not found", t, func() {

		ses := newTestSession(t)
		defer ses.Close()

		bh, bhStub := stubBackgroundExec()
		defer bhStub.Reset()

		pu := config.NewParameterUnit(&config.FrontendParameters{}, nil, nil, nil)
		pu.SV.SetDefaultValues()
		setPu("", pu)
		ctx := context.WithValue(context.TODO(), config.ParameterUnitKey, pu)
		rm, _ := NewRoutineManager(ctx, "")
		ses.rm = rm

		tenant := &TenantInfo{
			Tenant:        "test_tenant",
			User:          rootName,
			DefaultRole:   moAdminRoleName,
			TenantID:      1,
			UserID:        rootID,
			DefaultRoleID: moAdminRoleID,
		}
		ses.SetTenantInfo(tenant)
		ses.mrs = &MysqlResultSet{}

		ctx = context.WithValue(ctx, defines.TenantIDKey{}, uint32(1))

		// Setup mock result for publication info query - empty result (publication not found)
		pubQuerySQL := fmt.Sprintf(`SELECT account_id, account_name, pub_name, database_name, database_id, table_list, account_list 
			FROM mo_catalog.mo_pubs 
			WHERE account_name = '%s' AND pub_name = '%s'`, "pub_account", "nonexistent_pub")
		bh.sql2result[pubQuerySQL] = newMrsEmpty()

		ic := &InternalCmdGetSnapshotTs{
			snapshotName:    "test_snapshot",
			accountName:     "pub_account",
			publicationName: "nonexistent_pub",
		}

		execCtx := &ExecCtx{
			reqCtx: ctx,
			ses:    ses,
		}

		err := handleGetSnapshotTs(ses, execCtx, ic)
		convey.So(err, convey.ShouldNotBeNil)
		convey.So(err.Error(), convey.ShouldContainSubstring, "does not exist")
	})
}

func Test_handleGetDatabases(t *testing.T) {
	convey.Convey("handleGetDatabases success case", t, func() {

		ses := newTestSession(t)
		defer ses.Close()

		bh, bhStub := stubBackgroundExec()
		defer bhStub.Reset()

		pu := config.NewParameterUnit(&config.FrontendParameters{}, nil, nil, nil)
		pu.SV.SetDefaultValues()
		setPu("", pu)
		ctx := context.WithValue(context.TODO(), config.ParameterUnitKey, pu)
		rm, _ := NewRoutineManager(ctx, "")
		ses.rm = rm

		tenant := &TenantInfo{
			Tenant:        "test_tenant",
			User:          rootName,
			DefaultRole:   moAdminRoleName,
			TenantID:      1,
			UserID:        rootID,
			DefaultRoleID: moAdminRoleID,
		}
		ses.SetTenantInfo(tenant)
		ses.mrs = &MysqlResultSet{}

		ctx = context.WithValue(ctx, defines.TenantIDKey{}, uint32(1))

		// Setup mock result for publication info query (permission check)
		pubQuerySQL := fmt.Sprintf(`SELECT account_id, account_name, pub_name, database_name, database_id, table_list, account_list 
			FROM mo_catalog.mo_pubs 
			WHERE account_name = '%s' AND pub_name = '%s'`, "pub_account", "test_pub")
		bh.sql2result[pubQuerySQL] = newMrsForPublicationInfo(
			uint64(100), "pub_account", "test_pub", "test_db", uint64(1), "*", "test_tenant,all",
		)

		// Setup mock result for snapshot record query
		snapshotRecordSQL := fmt.Sprintf("select * from mo_catalog.mo_snapshots where sname = '%s'", "test_snapshot")
		bh.sql2result[snapshotRecordSQL] = newMrsForSnapshotRecord(
			"snap-001", "test_snapshot", int64(1234567890), "account", "", "", "", uint64(1),
		)

		// Setup mock result for database names query
		dbSQL := fmt.Sprintf("SELECT datname FROM mo_catalog.mo_database{MO_TS = %d} WHERE account_id = %d", int64(1234567890), 100)
		bh.sql2result[dbSQL] = newMrsForDatabaseNames([]string{"db1", "db2", "db3"})

		ic := &InternalCmdGetDatabases{
			snapshotName:    "test_snapshot",
			accountName:     "pub_account",
			publicationName: "test_pub",
		}

		execCtx := &ExecCtx{
			reqCtx: ctx,
			ses:    ses,
		}

		err := handleGetDatabases(ses, execCtx, ic)
		convey.So(err, convey.ShouldBeNil)

		// Verify result set contains the database names
		mrs := ses.GetMysqlResultSet()
		convey.So(mrs.GetColumnCount(), convey.ShouldEqual, 1)
		convey.So(mrs.GetRowCount(), convey.ShouldEqual, 3)
	})

	convey.Convey("handleGetDatabases snapshot not found", t, func() {

		ses := newTestSession(t)
		defer ses.Close()

		bh, bhStub := stubBackgroundExec()
		defer bhStub.Reset()

		pu := config.NewParameterUnit(&config.FrontendParameters{}, nil, nil, nil)
		pu.SV.SetDefaultValues()
		setPu("", pu)
		ctx := context.WithValue(context.TODO(), config.ParameterUnitKey, pu)
		rm, _ := NewRoutineManager(ctx, "")
		ses.rm = rm

		tenant := &TenantInfo{
			Tenant:        "test_tenant",
			User:          rootName,
			DefaultRole:   moAdminRoleName,
			TenantID:      1,
			UserID:        rootID,
			DefaultRoleID: moAdminRoleID,
		}
		ses.SetTenantInfo(tenant)
		ses.mrs = &MysqlResultSet{}

		ctx = context.WithValue(ctx, defines.TenantIDKey{}, uint32(1))

		// Setup mock result for publication info query
		pubQuerySQL := fmt.Sprintf(`SELECT account_id, account_name, pub_name, database_name, database_id, table_list, account_list 
			FROM mo_catalog.mo_pubs 
			WHERE account_name = '%s' AND pub_name = '%s'`, "pub_account", "test_pub")
		bh.sql2result[pubQuerySQL] = newMrsForPublicationInfo(
			uint64(100), "pub_account", "test_pub", "test_db", uint64(1), "*", "test_tenant,all",
		)

		// Setup mock result for snapshot record query - empty result (snapshot not found)
		snapshotRecordSQL := fmt.Sprintf("select * from mo_catalog.mo_snapshots where sname = '%s'", "nonexistent_snapshot")
		bh.sql2result[snapshotRecordSQL] = newMrsEmpty()

		ic := &InternalCmdGetDatabases{
			snapshotName:    "nonexistent_snapshot",
			accountName:     "pub_account",
			publicationName: "test_pub",
		}

		execCtx := &ExecCtx{
			reqCtx: ctx,
			ses:    ses,
		}

		err := handleGetDatabases(ses, execCtx, ic)
		convey.So(err, convey.ShouldNotBeNil)
		convey.So(err.Error(), convey.ShouldContainSubstring, "find 0 snapshot records")
	})

	convey.Convey("handleGetDatabases permission denied", t, func() {

		ses := newTestSession(t)
		defer ses.Close()

		bh, bhStub := stubBackgroundExec()
		defer bhStub.Reset()

		pu := config.NewParameterUnit(&config.FrontendParameters{}, nil, nil, nil)
		pu.SV.SetDefaultValues()
		setPu("", pu)
		ctx := context.WithValue(context.TODO(), config.ParameterUnitKey, pu)
		rm, _ := NewRoutineManager(ctx, "")
		ses.rm = rm

		tenant := &TenantInfo{
			Tenant:        "unauthorized_tenant",
			User:          rootName,
			DefaultRole:   moAdminRoleName,
			TenantID:      1,
			UserID:        rootID,
			DefaultRoleID: moAdminRoleID,
		}
		ses.SetTenantInfo(tenant)
		ses.mrs = &MysqlResultSet{}

		ctx = context.WithValue(ctx, defines.TenantIDKey{}, uint32(1))

		// Setup mock result for publication info query
		// account_list does NOT contain "unauthorized_tenant"
		pubQuerySQL := fmt.Sprintf(`SELECT account_id, account_name, pub_name, database_name, database_id, table_list, account_list 
			FROM mo_catalog.mo_pubs 
			WHERE account_name = '%s' AND pub_name = '%s'`, "pub_account", "test_pub")
		bh.sql2result[pubQuerySQL] = newMrsForPublicationInfo(
			uint64(100), "pub_account", "test_pub", "test_db", uint64(1), "*", "other_tenant",
		)

		ic := &InternalCmdGetDatabases{
			snapshotName:    "test_snapshot",
			accountName:     "pub_account",
			publicationName: "test_pub",
		}

		execCtx := &ExecCtx{
			reqCtx: ctx,
			ses:    ses,
		}

		err := handleGetDatabases(ses, execCtx, ic)
		convey.So(err, convey.ShouldNotBeNil)
		convey.So(err.Error(), convey.ShouldContainSubstring, "does not have permission")
	})

	convey.Convey("handleGetDatabases empty database list", t, func() {

		ses := newTestSession(t)
		defer ses.Close()

		bh, bhStub := stubBackgroundExec()
		defer bhStub.Reset()

		pu := config.NewParameterUnit(&config.FrontendParameters{}, nil, nil, nil)
		pu.SV.SetDefaultValues()
		setPu("", pu)
		ctx := context.WithValue(context.TODO(), config.ParameterUnitKey, pu)
		rm, _ := NewRoutineManager(ctx, "")
		ses.rm = rm

		tenant := &TenantInfo{
			Tenant:        "test_tenant",
			User:          rootName,
			DefaultRole:   moAdminRoleName,
			TenantID:      1,
			UserID:        rootID,
			DefaultRoleID: moAdminRoleID,
		}
		ses.SetTenantInfo(tenant)
		ses.mrs = &MysqlResultSet{}

		ctx = context.WithValue(ctx, defines.TenantIDKey{}, uint32(1))

		// Setup mock result for publication info query
		pubQuerySQL := fmt.Sprintf(`SELECT account_id, account_name, pub_name, database_name, database_id, table_list, account_list 
			FROM mo_catalog.mo_pubs 
			WHERE account_name = '%s' AND pub_name = '%s'`, "pub_account", "test_pub")
		bh.sql2result[pubQuerySQL] = newMrsForPublicationInfo(
			uint64(100), "pub_account", "test_pub", "test_db", uint64(1), "*", "test_tenant,all",
		)

		// Setup mock result for snapshot record query
		snapshotRecordSQL := fmt.Sprintf("select * from mo_catalog.mo_snapshots where sname = '%s'", "test_snapshot")
		bh.sql2result[snapshotRecordSQL] = newMrsForSnapshotRecord(
			"snap-001", "test_snapshot", int64(1234567890), "account", "", "", "", uint64(1),
		)

		// Setup mock result for database names query - empty result
		dbSQL := fmt.Sprintf("SELECT datname FROM mo_catalog.mo_database{MO_TS = %d} WHERE account_id = %d", int64(1234567890), 100)
		bh.sql2result[dbSQL] = newMrsForDatabaseNames([]string{})

		ic := &InternalCmdGetDatabases{
			snapshotName:    "test_snapshot",
			accountName:     "pub_account",
			publicationName: "test_pub",
		}

		execCtx := &ExecCtx{
			reqCtx: ctx,
			ses:    ses,
		}

		err := handleGetDatabases(ses, execCtx, ic)
		convey.So(err, convey.ShouldBeNil)

		// Verify result set is empty but has correct column
		mrs := ses.GetMysqlResultSet()
		convey.So(mrs.GetColumnCount(), convey.ShouldEqual, 1)
		convey.So(mrs.GetRowCount(), convey.ShouldEqual, 0)
	})

	convey.Convey("handleGetDatabases publication not found", t, func() {

		ses := newTestSession(t)
		defer ses.Close()

		bh, bhStub := stubBackgroundExec()
		defer bhStub.Reset()

		pu := config.NewParameterUnit(&config.FrontendParameters{}, nil, nil, nil)
		pu.SV.SetDefaultValues()
		setPu("", pu)
		ctx := context.WithValue(context.TODO(), config.ParameterUnitKey, pu)
		rm, _ := NewRoutineManager(ctx, "")
		ses.rm = rm

		tenant := &TenantInfo{
			Tenant:        "test_tenant",
			User:          rootName,
			DefaultRole:   moAdminRoleName,
			TenantID:      1,
			UserID:        rootID,
			DefaultRoleID: moAdminRoleID,
		}
		ses.SetTenantInfo(tenant)
		ses.mrs = &MysqlResultSet{}

		ctx = context.WithValue(ctx, defines.TenantIDKey{}, uint32(1))

		// Setup mock result for publication info query - empty result
		pubQuerySQL := fmt.Sprintf(`SELECT account_id, account_name, pub_name, database_name, database_id, table_list, account_list 
			FROM mo_catalog.mo_pubs 
			WHERE account_name = '%s' AND pub_name = '%s'`, "pub_account", "nonexistent_pub")
		bh.sql2result[pubQuerySQL] = newMrsEmpty()

		ic := &InternalCmdGetDatabases{
			snapshotName:    "test_snapshot",
			accountName:     "pub_account",
			publicationName: "nonexistent_pub",
		}

		execCtx := &ExecCtx{
			reqCtx: ctx,
			ses:    ses,
		}

		err := handleGetDatabases(ses, execCtx, ic)
		convey.So(err, convey.ShouldNotBeNil)
		convey.So(err.Error(), convey.ShouldContainSubstring, "does not exist")
	})
}

func Test_getAccountFromPublication(t *testing.T) {
	convey.Convey("getAccountFromPublication success case", t, func() {

		bh := newBackgroundExecTest()

		pu := config.NewParameterUnit(&config.FrontendParameters{}, nil, nil, nil)
		pu.SV.SetDefaultValues()
		setPu("", pu)
		ctx := context.WithValue(context.TODO(), config.ParameterUnitKey, pu)
		ctx = context.WithValue(ctx, defines.TenantIDKey{}, uint32(1))

		// Setup mock result for publication info query
		pubQuerySQL := fmt.Sprintf(`SELECT account_id, account_name, pub_name, database_name, database_id, table_list, account_list 
			FROM mo_catalog.mo_pubs 
			WHERE account_name = '%s' AND pub_name = '%s'`, "pub_account", "test_pub")
		bh.sql2result[pubQuerySQL] = newMrsForPublicationInfo(
			uint64(100), "pub_account", "test_pub", "test_db", uint64(1), "*", "test_tenant,all",
		)

		accountID, accountName, err := getAccountFromPublication(ctx, bh, "pub_account", "test_pub", "test_tenant")
		convey.So(err, convey.ShouldBeNil)
		convey.So(accountID, convey.ShouldEqual, uint64(100))
		convey.So(accountName, convey.ShouldEqual, "pub_account")
	})

	convey.Convey("getAccountFromPublication publication not found", t, func() {

		bh := newBackgroundExecTest()

		pu := config.NewParameterUnit(&config.FrontendParameters{}, nil, nil, nil)
		pu.SV.SetDefaultValues()
		setPu("", pu)
		ctx := context.WithValue(context.TODO(), config.ParameterUnitKey, pu)
		ctx = context.WithValue(ctx, defines.TenantIDKey{}, uint32(1))

		// Setup mock result for publication info query - empty result
		pubQuerySQL := fmt.Sprintf(`SELECT account_id, account_name, pub_name, database_name, database_id, table_list, account_list 
			FROM mo_catalog.mo_pubs 
			WHERE account_name = '%s' AND pub_name = '%s'`, "pub_account", "nonexistent_pub")
		bh.sql2result[pubQuerySQL] = newMrsEmpty()

		_, _, err := getAccountFromPublication(ctx, bh, "pub_account", "nonexistent_pub", "test_tenant")
		convey.So(err, convey.ShouldNotBeNil)
		convey.So(err.Error(), convey.ShouldContainSubstring, "does not exist")
	})

	convey.Convey("getAccountFromPublication permission denied", t, func() {

		bh := newBackgroundExecTest()

		pu := config.NewParameterUnit(&config.FrontendParameters{}, nil, nil, nil)
		pu.SV.SetDefaultValues()
		setPu("", pu)
		ctx := context.WithValue(context.TODO(), config.ParameterUnitKey, pu)
		ctx = context.WithValue(ctx, defines.TenantIDKey{}, uint32(1))

		// Setup mock result for publication info query
		// account_list does NOT contain "unauthorized_tenant"
		pubQuerySQL := fmt.Sprintf(`SELECT account_id, account_name, pub_name, database_name, database_id, table_list, account_list 
			FROM mo_catalog.mo_pubs 
			WHERE account_name = '%s' AND pub_name = '%s'`, "pub_account", "test_pub")
		bh.sql2result[pubQuerySQL] = newMrsForPublicationInfo(
			uint64(100), "pub_account", "test_pub", "test_db", uint64(1), "*", "other_tenant",
		)

		_, _, err := getAccountFromPublication(ctx, bh, "pub_account", "test_pub", "unauthorized_tenant")
		convey.So(err, convey.ShouldNotBeNil)
		convey.So(err.Error(), convey.ShouldContainSubstring, "does not have permission")
	})

	convey.Convey("getAccountFromPublication with 'all' in account_list", t, func() {

		bh := newBackgroundExecTest()

		pu := config.NewParameterUnit(&config.FrontendParameters{}, nil, nil, nil)
		pu.SV.SetDefaultValues()
		setPu("", pu)
		ctx := context.WithValue(context.TODO(), config.ParameterUnitKey, pu)
		ctx = context.WithValue(ctx, defines.TenantIDKey{}, uint32(1))

		// Setup mock result for publication info query with "all" in account_list
		pubQuerySQL := fmt.Sprintf(`SELECT account_id, account_name, pub_name, database_name, database_id, table_list, account_list 
			FROM mo_catalog.mo_pubs 
			WHERE account_name = '%s' AND pub_name = '%s'`, "pub_account", "test_pub")
		bh.sql2result[pubQuerySQL] = newMrsForPublicationInfo(
			uint64(100), "pub_account", "test_pub", "test_db", uint64(1), "*", "all",
		)

		// Any tenant should be able to access when account_list contains "all"
		accountID, accountName, err := getAccountFromPublication(ctx, bh, "pub_account", "test_pub", "any_tenant")
		convey.So(err, convey.ShouldBeNil)
		convey.So(accountID, convey.ShouldEqual, uint64(100))
		convey.So(accountName, convey.ShouldEqual, "pub_account")
	})
}

func TestLockedPublicationRejectsRetiredSubscriber(t *testing.T) {
	const (
		liveSQL = "select account_id from mo_catalog.mo_account where account_name = 'subscriber'"
		pubSQL  = "SELECT account_id, account_name, pub_name, database_name, database_id, table_list, account_list \n" +
			"\t\t\tFROM mo_catalog.mo_pubs \n" +
			"\t\t\tWHERE account_name = 'publisher' AND pub_name = 'pub' for update"
	)
	for _, test := range []struct {
		name       string
		liveID     uint64
		liveExists bool
		wantError  bool
	}{
		{name: "same generation", liveID: 27, liveExists: true},
		{name: "recreated name", liveID: 28, liveExists: true, wantError: true},
		{name: "dropped name", wantError: true},
	} {
		t.Run(test.name, func(t *testing.T) {
			bh := newBackgroundExecTest()
			if test.liveExists {
				bh.sql2result[liveSQL] = newMrsForCheckTenant([][]interface{}{{test.liveID, "subscriber", "open", 0}})
			} else {
				bh.sql2result[liveSQL] = newMrsForCheckTenant(nil)
			}
			bh.sql2result[pubSQL] = newMrsForPublicationInfo(100, "publisher", "pub", "db", 1, "*", "all")
			publisherID, _, err := lockAccountFromPublication(t.Context(), bh, "publisher", "pub", "subscriber", 27)
			if test.wantError {
				require.ErrorContains(t, err, "session is no longer active")
				require.Equal(t, []string{liveSQL}, bh.executedSQLs)
			} else {
				require.NoError(t, err)
				require.Equal(t, uint64(100), publisherID)
				require.Equal(t, []string{liveSQL, pubSQL}, bh.executedSQLs)
			}
			require.Equal(t, uint32(sysAccountID), bh.executionAccountIDs[0])
		})
	}
}

// newMrsForMoIndexes creates a MysqlResultSet for mo_indexes query
// columns: table_id, name, algo_table_type, index_table_name
func newMrsForMoIndexes(records [][]interface{}) *MysqlResultSet {
	mrs := &MysqlResultSet{}

	mrs.AddColumn(resultColumn("table_id", defines.MYSQL_TYPE_LONGLONG))

	mrs.AddColumn(resultColumn("name", defines.MYSQL_TYPE_VARCHAR))

	mrs.AddColumn(resultColumn("algo_table_type", defines.MYSQL_TYPE_VARCHAR))

	mrs.AddColumn(resultColumn("index_table_name", defines.MYSQL_TYPE_VARCHAR))

	for _, record := range records {
		mrs.AddRow(record)
	}

	return mrs
}

// Test_handleGetMoIndexes_GoodPath tests the good path of handleGetMoIndexes
func Test_handleGetMoIndexes_GoodPath(t *testing.T) {
	convey.Convey("handleGetMoIndexes good path - with snapshot", t, func() {

		ses := newTestSession(t)
		defer ses.Close()

		bh, bhStub := stubBackgroundExec()
		defer bhStub.Reset()

		pu := config.NewParameterUnit(&config.FrontendParameters{}, nil, nil, nil)
		pu.SV.SetDefaultValues()
		setPu("", pu)
		ctx := context.WithValue(context.TODO(), config.ParameterUnitKey, pu)
		rm, _ := NewRoutineManager(ctx, "")
		ses.rm = rm

		tenant := &TenantInfo{
			Tenant:        "test_tenant",
			User:          rootName,
			DefaultRole:   moAdminRoleName,
			TenantID:      1,
			UserID:        rootID,
			DefaultRoleID: moAdminRoleID,
		}
		ses.SetTenantInfo(tenant)
		ses.mrs = &MysqlResultSet{}

		ctx = context.WithValue(ctx, defines.TenantIDKey{}, uint32(1))

		// Setup mock result for publication info query
		pubQuerySQL := fmt.Sprintf(`SELECT account_id, account_name, pub_name, database_name, database_id, table_list, account_list 
			FROM mo_catalog.mo_pubs 
			WHERE account_name = '%s' AND pub_name = '%s'`, "pub_account", "test_pub")
		bh.sql2result[pubQuerySQL] = newMrsForPublicationInfo(
			uint64(100), "pub_account", "test_pub", "test_db", uint64(1), "*", "test_tenant,all",
		)

		// Setup mock result for snapshot record query
		snapshotRecordSQL := fmt.Sprintf("select * from mo_catalog.mo_snapshots where sname = '%s'", "test_snapshot")
		bh.sql2result[snapshotRecordSQL] = newMrsForSnapshotRecord(
			"snap-001", "test_snapshot", int64(1234567890), "account", "", "", "", uint64(1),
		)

		// Setup mock result for mo_indexes query with snapshot timestamp
		indexSQL := fmt.Sprintf("SELECT table_id, name, algo_table_type, index_table_name FROM mo_catalog.mo_indexes{MO_TS = %d} WHERE table_id = %d", int64(1234567890), 12345)
		bh.sql2result[indexSQL] = newMrsForMoIndexes([][]interface{}{
			{uint64(12345), "idx_primary", "", ""},
			{uint64(12345), "idx_name", "ivfflat", "__mo_index_idx_name"},
		})

		ic := &InternalCmdGetMoIndexes{
			tableId:                 12345,
			subscriptionAccountName: "pub_account",
			publicationName:         "test_pub",
			snapshotName:            "test_snapshot",
		}

		execCtx := &ExecCtx{
			reqCtx: ctx,
			ses:    ses,
		}

		err := handleGetMoIndexes(ses, execCtx, ic)
		convey.So(err, convey.ShouldBeNil)

		// Verify result set
		mrs := ses.GetMysqlResultSet()
		convey.So(mrs.GetColumnCount(), convey.ShouldEqual, uint64(4))
		convey.So(mrs.GetRowCount(), convey.ShouldEqual, uint64(2))
	})

	convey.Convey("handleGetMoIndexes good path - without snapshot (use current timestamp)", t, func() {

		ses := newTestSession(t)
		defer ses.Close()

		bh, bhStub := stubBackgroundExec()
		defer bhStub.Reset()

		pu := config.NewParameterUnit(&config.FrontendParameters{}, nil, nil, nil)
		pu.SV.SetDefaultValues()
		setPu("", pu)
		ctx := context.WithValue(context.TODO(), config.ParameterUnitKey, pu)
		rm, _ := NewRoutineManager(ctx, "")
		ses.rm = rm

		tenant := &TenantInfo{
			Tenant:        "test_tenant",
			User:          rootName,
			DefaultRole:   moAdminRoleName,
			TenantID:      1,
			UserID:        rootID,
			DefaultRoleID: moAdminRoleID,
		}
		ses.SetTenantInfo(tenant)
		ses.mrs = &MysqlResultSet{}

		ctx = context.WithValue(ctx, defines.TenantIDKey{}, uint32(1))

		// Setup mock result for publication info query
		pubQuerySQL := fmt.Sprintf(`SELECT account_id, account_name, pub_name, database_name, database_id, table_list, account_list 
			FROM mo_catalog.mo_pubs 
			WHERE account_name = '%s' AND pub_name = '%s'`, "pub_account", "test_pub")
		bh.sql2result[pubQuerySQL] = newMrsForPublicationInfo(
			uint64(100), "pub_account", "test_pub", "test_db", uint64(1), "*", "test_tenant,all",
		)

		// Setup mock result for mo_indexes query without snapshot (current timestamp)
		indexSQL := fmt.Sprintf("SELECT table_id, name, algo_table_type, index_table_name FROM mo_catalog.mo_indexes WHERE table_id = %d", 12345)
		bh.sql2result[indexSQL] = newMrsForMoIndexes([][]interface{}{
			{uint64(12345), "idx_primary", "", ""},
		})

		ic := &InternalCmdGetMoIndexes{
			tableId:                 12345,
			subscriptionAccountName: "pub_account",
			publicationName:         "test_pub",
			snapshotName:            "-", // Use "-" to indicate no snapshot
		}

		execCtx := &ExecCtx{
			reqCtx: ctx,
			ses:    ses,
		}

		err := handleGetMoIndexes(ses, execCtx, ic)
		convey.So(err, convey.ShouldBeNil)

		// Verify result set
		mrs := ses.GetMysqlResultSet()
		convey.So(mrs.GetColumnCount(), convey.ShouldEqual, uint64(4))
		convey.So(mrs.GetRowCount(), convey.ShouldEqual, uint64(1))
	})
}

// Test_handleInternalGetDdl_GoodPath tests the good path of handleInternalGetDdl
func Test_handleInternalGetDdl_GoodPath(t *testing.T) {
	convey.Convey("handleInternalGetDdl good path", t, func() {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		ses := newTestSession(t)
		defer ses.Close()

		bh, bhStub := stubBackgroundExec()
		defer bhStub.Reset()

		pu := config.NewParameterUnit(&config.FrontendParameters{}, nil, nil, nil)
		pu.SV.SetDefaultValues()
		setPu("", pu)
		ctx := context.WithValue(context.TODO(), config.ParameterUnitKey, pu)
		rm, _ := NewRoutineManager(ctx, "")
		ses.rm = rm

		tenant := &TenantInfo{
			Tenant:        "test_tenant",
			User:          rootName,
			DefaultRole:   moAdminRoleName,
			TenantID:      1,
			UserID:        rootID,
			DefaultRoleID: moAdminRoleID,
		}
		ses.SetTenantInfo(tenant)
		ses.mrs = &MysqlResultSet{}

		ctx = context.WithValue(ctx, defines.TenantIDKey{}, uint32(1))

		// Setup mock engine and txn handler
		mockEng := mock_frontend.NewMockEngine(ctrl)
		mockEng.EXPECT().New(gomock.Any(), gomock.Any()).Return(nil).AnyTimes()

		mockTxnOp := mock_frontend.NewMockTxnOperator(ctrl)
		mockTxnOp.EXPECT().Commit(gomock.Any()).Return(nil).AnyTimes()
		mockTxnOp.EXPECT().Rollback(gomock.Any()).Return(nil).AnyTimes()
		mockTxnOp.EXPECT().Status().Return(txn.TxnStatus_Active).AnyTimes()
		mockTxnOp.EXPECT().TryEnterRunSqlWithTokenAndSQL(gomock.Any(), gomock.Any()).Return(uint64(1), nil).AnyTimes()
		mockTxnOp.EXPECT().ExitRunSqlWithToken(gomock.Any()).Return().AnyTimes()
		mockTxnOp.EXPECT().SetFootPrints(gomock.Any(), gomock.Any()).Return().AnyTimes()
		mockTxnOp.EXPECT().GetWorkspace().Return(newTestWorkspace()).AnyTimes()

		// Setup TxnHandler with mock engine and txn
		txnHandler := InitTxnHandler("", mockEng, ctx, mockTxnOp)
		ses.txnHandler = txnHandler

		// Setup mock result for publication info query
		pubQuerySQL := fmt.Sprintf(`SELECT account_id, account_name, pub_name, database_name, database_id, table_list, account_list 
			FROM mo_catalog.mo_pubs 
			WHERE account_name = '%s' AND pub_name = '%s'`, "pub_account", "test_pub")
		bh.sql2result[pubQuerySQL] = newMrsForPublicationInfo(
			uint64(100), "pub_account", "test_pub", "test_db", uint64(1), "*", "test_tenant,all",
		)

		// Setup mock result for snapshot record query
		snapshotRecordSQL := fmt.Sprintf("select * from mo_catalog.mo_snapshots where sname = '%s'", "test_snapshot")
		bh.sql2result[snapshotRecordSQL] = newMrsForSnapshotRecord(
			"snap-001", "test_snapshot", int64(1234567890), "table", "sys", "test_db", "test_table", uint64(1),
		)

		// Stub ComputeDdlBatchWithSnapshotFunc to return a mock batch
		mp := ses.GetMemPool()
		mockBatch := newDdlBatchForTest(mp, [][]interface{}{
			{"test_db", "test_table", int64(100), "CREATE TABLE test_table (id INT)"},
		})

		ddlStub := gostub.Stub(&ComputeDdlBatchWithSnapshotFunc, func(
			ctx context.Context,
			databaseName string,
			tableName string,
			eng engine.Engine,
			mp *mpool.MPool,
			txnOp TxnOperator,
			snapshotTs int64,
		) (*batch.Batch, error) {
			return mockBatch, nil
		})
		defer ddlStub.Reset()

		ic := &InternalCmdGetDdl{
			snapshotName:            "test_snapshot",
			subscriptionAccountName: "pub_account",
			publicationName:         "test_pub",
			level:                   "table",
			dbName:                  "test_db",
			tableName:               "test_table",
		}

		execCtx := &ExecCtx{
			reqCtx: ctx,
			ses:    ses,
		}

		err := handleInternalGetDdl(ses, execCtx, ic)
		convey.So(err, convey.ShouldBeNil)

		// Verify result set
		mrs := ses.GetMysqlResultSet()
		convey.So(mrs.GetColumnCount(), convey.ShouldEqual, uint64(4))
		convey.So(mrs.GetRowCount(), convey.ShouldEqual, uint64(1))
	})
}

// newDdlBatchForTest creates a batch for DDL test
// columns: dbname, tablename, tableid, tablesql
func newDdlBatchForTest(mp *mpool.MPool, records [][]interface{}) *batch.Batch {
	bat := batch.NewWithSize(4)
	bat.Vecs = []*vector.Vector{
		vector.NewVec(types.T_varchar.ToType(), mp),
		vector.NewVec(types.T_varchar.ToType(), mp),
		vector.NewVec(types.T_int64.ToType(), mp),
		vector.NewVec(types.T_varchar.ToType(), mp),
	}

	for _, record := range records {
		_ = vector.AppendBytes(bat.Vecs[0], []byte(record[0].(string)), false, mp)
		_ = vector.AppendBytes(bat.Vecs[1], []byte(record[1].(string)), false, mp)
		_ = vector.AppendFixed[int64](bat.Vecs[2], record[2].(int64), false, mp)
		_ = vector.AppendBytes(bat.Vecs[3], []byte(record[3].(string)), false, mp)
	}
	bat.SetRowCount(len(records))

	return bat
}

// TestDataBranchAuditFkDepsEscapesQuotedNames verifies every FK dependency
// lookup used by CLONE, snapshot restore, and PITR restore. Legal quoted
// identifiers must survive the SQL literal boundary and still produce the
// dependency order consumed by the restore path (issue #26144).
func TestRestoreSnapshotUsesLifecycleOwnerTxn(t *testing.T) {

	ctx := context.Background()
	ses := newTestSession(t)
	defer ses.Close()
	bh := newBackgroundExecTest()
	beginErr := errors.New("begin failed")
	bh.sql2err["begin;"] = beginErr
	oldNewBackgroundExec := NewBackgroundExec
	defer func() { NewBackgroundExec = oldNewBackgroundExec }()
	forcedPessimisticRC := false
	NewBackgroundExec = func(_ context.Context, _ FeSession, opts ...*BackgroundExecOption) BackgroundExec {
		for _, opt := range opts {
			forcedPessimisticRC = forcedPessimisticRC || opt != nil && opt.forcePessimisticRC
		}
		return bh
	}

	_, err := doRestoreSnapshot(ctx, ses, &tree.RestoreSnapShot{})
	require.ErrorIs(t, err, beginErr)
	require.True(t, forcedPessimisticRC)
}

func TestDropSnapshotUsesLifecycleOwnerTxn(t *testing.T) {

	ctx := context.Background()
	ses := newTestSession(t)
	defer ses.Close()
	ses.SetTenantInfo(&TenantInfo{
		Tenant:      sysAccountName,
		DefaultRole: moAdminRoleName,
	})
	bh := newBackgroundExecTest()
	beginErr := errors.New("begin failed")
	bh.sql2err["begin;"] = beginErr
	oldNewBackgroundExec := NewBackgroundExec
	defer func() { NewBackgroundExec = oldNewBackgroundExec }()
	forcedPessimisticRC := false
	NewBackgroundExec = func(_ context.Context, _ FeSession, opts ...*BackgroundExecOption) BackgroundExec {
		for _, opt := range opts {
			forcedPessimisticRC = forcedPessimisticRC || opt != nil && opt.forcePessimisticRC
		}
		return bh
	}

	err := doDropSnapshot(ctx, ses, &tree.DropSnapShot{})
	require.ErrorIs(t, err, beginErr)
	require.True(t, forcedPessimisticRC)
}

func TestValidateAccountLifecycleTxnRejectsOptimistic(t *testing.T) {
	ctrl := gomock.NewController(t)
	txnOp := mock_frontend.NewMockTxnOperator(ctrl)
	txnOp.EXPECT().Txn().Return(txn.TxnMeta{Mode: txn.TxnMode_Optimistic})

	err := validateAccountLifecycleTxn(context.Background(), txnOp)
	require.ErrorContains(t, err, "require a pessimistic transaction")

	txnOp.EXPECT().Txn().Return(txn.TxnMeta{Mode: txn.TxnMode_Pessimistic})
	require.NoError(t, validateAccountLifecycleTxn(context.Background(), txnOp))
	require.Error(t, validateAccountLifecycleTxn(context.Background(), nil))
}

func TestDataBranchAuditFkDepsEscapesQuotedNames(t *testing.T) {

	ses := newTestSession(t)
	defer ses.Close()

	pu := config.NewParameterUnit(&config.FrontendParameters{}, nil, nil, nil)
	pu.SV.SetDefaultValues()
	setPu("", pu)
	ctx := context.WithValue(context.TODO(), config.ParameterUnitKey, pu)
	rm, _ := NewRoutineManager(ctx, "")
	ses.rm = rm

	tenant := GetBackgroundTenant()
	ses.SetTenantInfo(tenant)
	ctx = context.WithValue(ctx, defines.TenantIDKey{}, uint32(sysAccountID))

	const (
		dbName  = `db'name\part`
		tblName = `child'name\part`
		refDB   = `parent'db`
		refTbl  = `parent'table`
		baseSQL = "select db_name, table_name, refer_db_name, refer_table_name from mo_catalog.mo_foreign_keys"
		filters = ` where db_name = 'db''name\\part' and table_name = 'child''name\\part'`
	)
	wantOrder := []string{genKey(refDB, refTbl), genKey(dbName, tblName)}
	result := newMrsForPitrRecord([][]interface{}{{dbName, tblName, refDB, refTbl}})

	tests := []struct {
		name string
		sql  string
		run  func(*backgroundExecTest) ([]string, error)
	}{{
		name: "clone and snapshot",
		sql:  baseSQL + filters,
		run: func(bh *backgroundExecTest) ([]string, error) {
			return fkTablesTopoSort(ctx, bh, nil, dbName, tblName, nil)
		},
	}, {
		name: "pitr restore",
		sql:  baseSQL + " {MO_TS = 42}" + filters,
		run: func(bh *backgroundExecTest) ([]string, error) {
			return fkTablesTopoSortInPitrRestore(ctx, bh, 42, dbName, tblName, nil)
		},
	}, {
		name: "cross-account snapshot restore",
		sql:  baseSQL + " {MO_TS = 42}" + filters,
		run: func(bh *backgroundExecTest) ([]string, error) {
			return fkTablesTopoSortWithTS(ctx, bh, dbName, tblName, 42, 7, 8, nil)
		},
	}}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			bh := newBackgroundExecTest()
			bh.sql2result[tc.sql] = result

			got, err := tc.run(bh)
			require.NoError(t, err)
			require.Equal(t, wantOrder, got)
			require.Equal(t, []string{tc.sql}, bh.executedSQLs)
		})
	}
}

func TestPitrRecreateTableStopsBeforeDropOnForeignKeyLookupFailure(t *testing.T) {
	ctx := defines.AttachAccountId(context.Background(), uint32(sysAccountID))
	info := &tableInfo{dbName: "issue_30393_db", tblName: "issue_30393_table"}
	lookup := fmt.Sprintf(checkTableIsMasterFormat,
		quoteSQLStringLiteral(info.dbName), quoteSQLStringLiteral(info.tblName))

	t.Run("failed lookup propagates and prevents mutation", func(t *testing.T) {
		bh := newBackgroundExecTest()
		wantErr := errors.New("injected foreign key metadata lookup failure")
		bh.sql2err[lookup] = wantErr
		err := reCreateTableWithPitr(ctx, "", bh, "pitr_30393", 123, info, false)
		require.ErrorIs(t, err, wantErr)
		require.Equal(t, []string{lookup}, bh.executedSQLs,
			"a failed metadata read must never be followed by USE, DROP, or CLONE")
	})

	t.Run("referenced table is skipped", func(t *testing.T) {
		bh := newBackgroundExecTest()
		bh.sql2result[lookup] = newMrsForRestoreStringRows(
			[]string{"db_name", "table_name"}, [][]interface{}{{"child_db", "child_table"}})
		require.NoError(t, reCreateTableWithPitr(ctx, "", bh, "pitr_30393", 123, info, false))
		require.Equal(t, []string{lookup}, bh.executedSQLs)
		bh.executedSQLs = nil
		err := reCreateTableWithPitr(ctx, "", bh, "pitr_30393", 123, info, true)
		require.ErrorContains(t, err, "can not restore table 'issue_30393_db.issue_30393_table' referenced by some foreign key constraint")
		require.Equal(t, []string{lookup}, bh.executedSQLs)
	})

	t.Run("healthy lookup continues restore", func(t *testing.T) {
		bh := newBackgroundExecTest()
		bh.sql2result[lookup] = newMrsForRestoreStringRows([]string{"db_name"}, nil)
		require.NoError(t, reCreateTableWithPitr(ctx, "", bh, "pitr_30393", 123, info, false))
		require.Equal(t, lookup, bh.executedSQLs[0])
		require.Contains(t, bh.executedSQLs, useDatabaseSQL(info.dbName))
		require.Contains(t, bh.executedSQLs, dropTableIfExistsSQL("", info.tblName))
		require.Contains(t, bh.executedSQLs, restoreTableDataByTsSQL(info.dbName, info.tblName, 123))
	})
}

func TestTenantRestoreSnapshotLookup(t *testing.T) {
	tenant := &TenantInfo{Tenant: "protected_a", TenantID: 42}
	ctx := defines.AttachAccountId(t.Context(), tenant.GetTenantID())
	const local = "select * from mo_catalog.mo_snapshots where sname = 'snap'"
	const managed = local + " and level = 'account' and obj_id = 42 and account_name = 'protected_a' and kind != 'branch' and sname not like 'ccpr_%'"
	bh := newBackgroundExecTest()
	bh.sql2result[local] = newMrsForSqlForShowDatabases(nil)
	bh.sql2result[managed] = newMrsForSnapshotRecord("1", "snap", 100, "account", "protected_a", "", "", 42)

	_, err := getSnapshotByName(ctx, bh, "snap")
	require.ErrorContains(t, err, "find 0 snapshot records")
	require.Equal(t, []uint32{42}, bh.executionAccountIDs)
	record, err := lookupSnapshotByName(ctx, bh, "snap", tenant)
	require.NoError(t, err)
	require.Equal(t, int64(100), record.ts)
	require.Equal(t, []uint32{42, 42, 0}, bh.executionAccountIDs)

	pinned := context.WithValue(ctx, restoreAccountSnapshotKey{}, record)
	got, err := resolveSnapshotRecord(pinned, bh, "snap")
	require.NoError(t, err)
	require.Same(t, record, got)
	_, err = resolveSnapshotRecord(defines.AttachAccountId(pinned, 43), bh, "snap")
	require.ErrorContains(t, err, "find 0 snapshot records")

	bh.sql2result[local] = newMrsForSnapshotRecord("2", "snap", 200, "account", "protected_a", "", "", 42)
	got, err = lookupSnapshotByName(ctx, bh, "snap", tenant)
	require.NoError(t, err)
	require.Equal(t, int64(200), got.ts)
	bh.sql2err[local] = errors.New("catalog read failed")
	_, err = lookupSnapshotByName(ctx, bh, "snap", tenant)
	require.ErrorIs(t, err, bh.sql2err[local])
	require.Equal(t, []uint32{42, 42, 0, 43, 42, 42}, bh.executionAccountIDs)
}

func TestClusterSubscriptionViewOrder(t *testing.T) {
	for _, lower := range []int64{0, 1} {
		t.Run(fmt.Sprint(lower), func(t *testing.T) {
			views := make(map[string]*tableInfo)
			add := func(db, name, def, sql string) *tableInfo {
				v := &tableInfo{dbName: db, tblName: name, viewDef: def, createSql: sql}
				views[genKey(db, name)] = v
				return v
			}
			// A subscription binds the publisher's physical database, but
			// the restore dependency is the subscriber's local alias.
			direct := add("localdb", "v", `{"dependencies":[{"database_name":"app","relation_name":"t","subscription_name":"remote"}]}`, "")
			middle := add("otherdb", "v", `{"dependencies":[{"database_name":"localdb","relation_name":"v"}]}`, "")
			top := add("report", "v", "", "create view report.v as select * from otherdb.v")
			legacy := add("report", "old_v", `{"DefaultDatabase":"remote"}`, "create view report.old_v as select * from sales")
			independent := add("localdb", "published", "", "create view localdb.published as select * from app.t")
			cte := add("localdb", "cte_v", "", "create view localdb.cte_v as with v as (select 1 as id) select * from v")
			mixed := add("report", "mixed", "", "create view report.mixed as select * from Remote.t")
			malformed := add("localdb", "broken", "{", "")
			subs := map[string]*subDbRestoreRecord{genKey("7", "remote"): {dbName: "remote", sourceAccount: 7, targetAccount: 11}}
			deferred := takeSubscriptionViews(t.Context(), views, subs, lower)
			for _, v := range []*tableInfo{direct, middle, top, legacy} {
				require.Same(t, v, deferred[genKey(v.dbName, v.tblName)], v.tblName)
			}
			for _, v := range []*tableInfo{independent, cte, malformed} {
				require.Same(t, v, views[genKey(v.dbName, v.tblName)], v.tblName)
			}
			require.Equal(t, lower != 0, deferred[genKey("report", "mixed")] == mixed)
			require.Len(t, deferred, 4+int(lower))
			require.Len(t, views, 4-int(lower))
		})
	}
}

func TestClusterRestorePreflightsRecreatedSubscriber(t *testing.T) {
	const sql = `select reldatabase, relname, viewdef from mo_catalog.mo_tables {MO_TS = 100} where account_id = 1 and relkind = 'v' and viewdef like '%"subscription_name"%'`
	ctx := defines.AttachAccountId(t.Context(), uint32(sysAccountID))
	ses := newTestSession(t)
	defer ses.Close()
	for _, reused := range []bool{false, true} {
		bh := newBackgroundExecTest()
		live := [][]interface{}{{"2", "keep_me"}}
		if reused {
			live = append(live, []interface{}{"3", "reader"})
		}
		bh.sql2result[getCurrentExistsAccountsFmt] = newMrsForRestoreStringRows([]string{"account_id", "account_name"}, live)
		past := fmt.Sprintf(getPastAccountsFmt, 100)
		bh.sql2result[past] = newMrsForRestoreStringRows(
			[]string{"account_id", "account_name", "admin_name", "comments"},
			[][]interface{}{{"1", "reader", "admin", ""}})
		bh.sql2result[sql] = newMrsForRestoreStringRows(
			[]string{"reldatabase", "relname", "viewdef"},
			[][]interface{}{{"app", "v", `{"dependencies":[{"subscription_name":"sales"}]}`}})
		err := restoreToCluster(ctx, ses, bh, "snap", 100, nil)
		require.True(t, moerr.IsMoErrCode(err, moerr.ErrNotSupported), "%v", err)
		require.ErrorContains(t, err, "app.v")
		require.Equal(t, []string{getCurrentExistsAccountsFmt, past, sql}, bh.executedSQLs)
	}
	// A column name or literal matching the SQL prefilter is not a binding.
	bh := newBackgroundExecTest()
	bh.sql2result[sql] = newMrsForRestoreStringRows(
		[]string{"reldatabase", "relname", "viewdef"},
		[][]interface{}{{"app", "v", `{"dependencies":[{"relation_name":"subscription_name"}]}`}})
	require.NoError(t, preflightRecreatedSubscriber(ctx, bh, 100, 1))
}

func TestClusterSubscriptionViewLegacyDependencies(t *testing.T) {
	const (
		sql   = "create view report.v as with x as (select id from remote.sales) select id, currval('report.s') as n from x"
		bound = `{"dependencies":[{"database_name":"publisher","relation_name":"sales","subscription_name":"remote"}]}`
	)
	ctx := t.Context()
	subs := map[string]*subDbRestoreRecord{"sub": {dbName: "remote"}}
	for _, def := range []string{bound, ""} {
		sales := &tableInfo{dbName: "report", tblName: "v", createSql: sql, viewDef: def}
		top := &tableInfo{dbName: "localdb", tblName: "top_v", createSql: "create view localdb.top_v as select id from report.v"}
		local := &tableInfo{dbName: "localdb", tblName: "unrelated", createSql: "create view localdb.unrelated as select currval('report.s') from dual"}
		views := map[string]*tableInfo{"sales": sales, "top": top, "local": local}
		deferred := takeSubscriptionViews(ctx, views, subs, 1)
		require.Equal(t, map[string]*tableInfo{"sales": sales, "top": top}, deferred)
		require.Equal(t, map[string]*tableInfo{"local": local}, views)
	}

	// A local view may depend on a subscription without itself being publishable.
	refs, err := parsePublicationViewRelationRefs(ctx, &plan.ViewData{Stmt: sql}, "report", "v", 1, "")
	require.ErrorContains(t, err, "sequence function")
	require.Nil(t, refs)
}

func TestRestoreKeepsViewStatementWithDateBinding(t *testing.T) {
	const stmt = "create view v as select cast(s as date) as d from t"
	info := &tableInfo{dbName: "db", tblName: "v", typ: view, relKind: catalog.SystemViewRel,
		viewDef: `{"Stmt":"` + stmt + `","DefaultDatabase":"db"}`}
	restored, err := fillTableCreateSQLsForRestore("", "snapshot", []*tableInfo{info}, func(*tableInfo) (string, error) {
		return "", moerr.NewNotSupportedNoCtx("standalone SHOW cannot preserve this cast")
	})
	require.NoError(t, err)
	require.Len(t, restored, 1)
	require.Equal(t, stmt, restored[0].createSql)
	require.NotContains(t, restored[0].viewDef, "compact_date_cast")
	statements, err := parseViewCreateSQLForRestore(t.Context(), restored[0], 1)
	require.NoError(t, err)
	require.Len(t, statements, 1)
	defer statements[0].Free()
	require.IsType(t, &tree.CreateView{}, statements[0])

	// Current and definition-less views retain the ordinary lookup, including
	// its handling of stale catalog rows.
	for _, def := range []string{"", `{"Stmt":"` + stmt + `","compact_date_cast":true}`} {
		info.viewDef = def
		_, err = fillTableCreateSQLsForRestore("", "snapshot", []*tableInfo{info}, func(*tableInfo) (string, error) {
			return "", moerr.NewInternalErrorNoCtx("lookup failed")
		})
		require.ErrorContains(t, err, "lookup failed")
	}
	info.viewDef = "{"
	_, err = fillTableCreateSQLsForRestore("", "snapshot", []*tableInfo{info}, nil)
	require.Error(t, err)
}
