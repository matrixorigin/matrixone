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

package frontend

import (
	"context"
	"encoding/json"
	"math"
	"testing"

	"github.com/golang/mock/gomock"
	"github.com/stretchr/testify/require"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/config"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/defines"
	mock_frontend "github.com/matrixorigin/matrixone/pkg/frontend/test"
	planpb "github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/pb/txn"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect/mysql"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	plan2 "github.com/matrixorigin/matrixone/pkg/sql/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/explain"
)

func TestShowTableStatusCollationDerivation(t *testing.T) {
	ctx := context.Background()

	buildTableDef := func(ddl string) *planpb.TableDef {
		t.Helper()
		stmt, err := mysql.ParseOne(ctx, ddl, 1)
		require.NoError(t, err, ddl)
		defer stmt.Free()
		opt := plan2.NewMockOptimizer(true)
		p, err := plan2.BuildPlan(opt.CurrentContext(), stmt, false)
		require.NoError(t, err, ddl)
		return p.GetDdl().GetCreateTable().GetTableDef()
	}

	t.Run("declared collations from CREATE TABLE", func(t *testing.T) {
		for _, tc := range []struct {
			name string
			ddl  string
			want string
		}{
			{
				name: "explicit utf8mb4_general_ci",
				ddl:  "CREATE TABLE t (id INT PRIMARY KEY) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_general_ci",
				want: "utf8mb4_general_ci",
			},
			{
				name: "explicit utf8mb4_unicode_ci",
				ddl:  "CREATE TABLE t (id INT PRIMARY KEY) DEFAULT CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci",
				want: "utf8mb4_unicode_ci",
			},
			{
				name: "explicit utf8mb4_0900_ai_ci",
				ddl:  "CREATE TABLE t (id INT PRIMARY KEY) COLLATE=utf8mb4_0900_ai_ci",
				want: "utf8mb4_0900_ai_ci",
			},
			{
				name: "charset utf8mb4 only uses branch default",
				ddl:  "CREATE TABLE t (id INT PRIMARY KEY) DEFAULT CHARSET=utf8mb4",
				want: "utf8mb4_bin",
			},
			{
				name: "charset latin1 only maps to latin1_swedish_ci",
				ddl:  "CREATE TABLE t (id INT PRIMARY KEY) DEFAULT CHARSET=latin1",
				want: "latin1_swedish_ci",
			},
			{
				name: "charset binary maps to binary",
				ddl:  "CREATE TABLE t (id INT PRIMARY KEY) DEFAULT CHARSET=binary",
				want: "binary",
			},
			{
				name: "default table without options uses server default",
				ddl:  "CREATE TABLE t (id INT PRIMARY KEY)",
				want: "utf8mb4_bin",
			},
		} {
			t.Run(tc.name, func(t *testing.T) {
				tableDef := buildTableDef(tc.ddl)
				require.Equal(t, tc.want, showTableStatusCollation(ctx, tableDef))
			})
		}
	})

	t.Run("legacy table fallbacks", func(t *testing.T) {
		require.Equal(t, "", showTableStatusCollation(ctx, nil))
		require.Equal(t, "", showTableStatusCollation(ctx, &planpb.TableDef{
			TableType: catalog.SystemOrdinaryRel,
			Createsql: "CREATE TABLE t (id INT PRIMARY KEY)",
		}))
		require.Equal(t, "utf8mb4_general_ci", showTableStatusCollation(ctx, &planpb.TableDef{
			TableType: catalog.SystemOrdinaryRel,
			Createsql: "CREATE TABLE t (id INT PRIMARY KEY) DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_general_ci",
		}))
		require.Equal(t, "utf8mb4_unicode_ci", showTableStatusCollation(ctx, &planpb.TableDef{
			TableType: catalog.SystemOrdinaryRel,
			Createsql: "CREATE TABLE t (id INT PRIMARY KEY) DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci",
		}))
	})
}

func TestHandleShowTableStatusPopulatesDeclaredCollation(t *testing.T) {
	ctx := defines.AttachAccountId(context.Background(), 0)

	for _, tc := range []struct {
		name      string
		tableDef  *planpb.TableDef
		wantValue any
	}{
		{
			name: "utf8mb4_general_ci",
			tableDef: &planpb.TableDef{
				TableType:      catalog.SystemClusterRel,
				DefaultCharset: types.EnumCollationGeneralCI,
			},
			wantValue: "utf8mb4_general_ci",
		},
		{
			name: "utf8mb4_unicode_ci",
			tableDef: &planpb.TableDef{
				TableType: catalog.SystemClusterRel,
				EnumUnsupportedDefault: &planpb.EnumUnsupportedDefault{
					Charset:   "utf8mb4",
					Collation: "utf8mb4_unicode_ci",
				},
			},
			wantValue: "utf8mb4_unicode_ci",
		},
		{
			name: "legacy default preserved",
			tableDef: &planpb.TableDef{
				TableType: catalog.SystemClusterRel,
			},
			wantValue: []byte("utf8mb4_bin"),
		},
		{
			name: "view remains nil",
			tableDef: &planpb.TableDef{
				TableType:      catalog.SystemViewRel,
				DefaultCharset: types.EnumCollationGeneralCI,
			},
			wantValue: nil,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctrl := gomock.NewController(t)
			defer ctrl.Finish()

			relation := mock_frontend.NewMockRelation(ctrl)
			relation.EXPECT().GetTableDef(gomock.Any()).Return(tc.tableDef).AnyTimes()

			database := mock_frontend.NewMockDatabase(ctrl)
			database.EXPECT().IsSubscription(gomock.Any()).Return(false).AnyTimes()
			database.EXPECT().Relation(gomock.Any(), gomock.Any(), nil).Return(relation, nil).AnyTimes()

			eng := mock_frontend.NewMockEngine(ctrl)
			eng.EXPECT().New(gomock.Any(), gomock.Any()).Return(nil).AnyTimes()
			eng.EXPECT().Database(gomock.Any(), gomock.Any(), nil).Return(database, nil).AnyTimes()

			txnOperator := mock_frontend.NewMockTxnOperator(ctrl)
			txnOperator.EXPECT().Commit(gomock.Any()).Return(nil).AnyTimes()
			txnOperator.EXPECT().Rollback(gomock.Any()).Return(nil).AnyTimes()
			txnOperator.EXPECT().Status().Return(txn.TxnStatus_Active).AnyTimes()
			txnOperator.EXPECT().TryEnterRunSqlWithTokenAndSQL(gomock.Any(), gomock.Any()).Return(uint64(1), nil).AnyTimes()
			txnOperator.EXPECT().ExitRunSqlWithToken(gomock.Any()).Return().AnyTimes()

			txnClient := mock_frontend.NewMockTxnClient(ctrl)
			txnClient.EXPECT().New(gomock.Any(), gomock.Any()).Return(txnOperator, nil).AnyTimes()

			sv, err := getSystemVariables("test/system_vars_config.toml")
			require.NoError(t, err)
			pu := config.NewParameterUnit(sv, eng, txnClient, nil)
			pu.SV.SkipCheckUser = true
			setPu("", pu)
			setSessionAlloc("", NewLeakCheckAllocator())
			ioses, err := NewIOSession(&testConn{}, pu, "")
			require.NoError(t, err)
			pu.StorageEngine = eng
			pu.TxnClient = txnClient
			proto := NewMysqlClientProtocol("", 0, ioses, 1024, pu.SV)

			ses := NewSession(ctx, "", proto, nil)
			ses.SetTenantInfo(&TenantInfo{
				Tenant:   "sys",
				TenantID: 0,
				User:     DefaultTenantMoAdmin,
			})
			ses.mrs = &MysqlResultSet{}
			ses.SetDatabaseName("testdb")
			ses.data = [][]any{{
				[]byte(catalog.MO_TABLES), nil, nil, nil, nil, nil, nil, nil, nil,
				nil, nil, nil, nil, []byte("utf8mb4_bin"), nil, nil, nil, uint32(0), nil,
			}}
			proto.SetSession(ses)

			ec := newTestExecCtx(ctx, ctrl)
			require.NoError(t, handleShowTableStatus(ses, ec, &tree.ShowTableStatus{DbName: "testdb"}))
			require.Equal(t, uint64(1), ses.GetMysqlResultSet().GetRowCount())
			row, err := ses.GetMysqlResultSet().GetRow(ctx, 0)
			require.NoError(t, err)
			require.Equal(t, tc.wantValue, row[showTableStatusCollationIdx])
		})
	}
}

func TestWriteExplainResultSetsStableJSONMetadata(t *testing.T) {
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()
	ses := newTestSession(t, ctrl)
	ctx := context.Background()
	query := &planpb.Query{
		StmtType: planpb.Query_SELECT,
		Nodes:    []*planpb.Node{{NodeId: 0, NodeType: planpb.Node_VALUE_SCAN}},
		Steps:    []int32{0},
	}
	stmt := tree.NewExplainStmt(&tree.Select{}, "json")
	stmt.Options = []tree.OptionElem{{Name: tree.FormatOption, Value: "json"}}

	err := writeExplainResult(
		ctx,
		ses,
		stmt,
		&planpb.Plan{Plan: &planpb.Plan_Query{Query: query}},
		&explain.ExplainOptions{Format: explain.EXPLAIN_FORMAT_JSON},
		"",
		nil,
	)
	require.NoError(t, err)
	require.Equal(t, uint64(1), ses.GetMysqlResultSet().GetRowCount())
	column, err := ses.GetMysqlResultSet().GetColumn(ctx, 0)
	require.NoError(t, err)
	mysqlColumn := column.(*MysqlColumn)
	require.Equal(t, "EXPLAIN", mysqlColumn.Name())
	require.Equal(t, defines.MYSQL_TYPE_VAR_STRING, mysqlColumn.ColumnType())
	require.Equal(t, uint32(math.MaxUint32), mysqlColumn.Length())

	raw, err := ses.GetMysqlResultSet().GetString(ctx, 0, 0)
	require.NoError(t, err)
	var decoded map[string]any
	require.NoError(t, json.Unmarshal([]byte(raw), &decoded))
	require.Contains(t, decoded, "query_block")
	require.Contains(t, decoded, "matrixone")
}

func TestWriteExplainJSONMalformedLiteralHasNoResult(t *testing.T) {
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()
	ses := newTestSession(t, ctrl)
	query := &planpb.Query{
		StmtType: planpb.Query_SELECT,
		Nodes: []*planpb.Node{{
			NodeId:   0,
			NodeType: planpb.Node_PROJECT,
			ProjectList: []*planpb.Expr{{
				Expr: &planpb.Expr_Vec{Vec: &planpb.LiteralVec{Data: []byte{1, 2, 3}}},
			}},
		}},
		Steps: []int32{0},
	}
	stmt := tree.NewExplainStmt(&tree.Select{}, "json")
	stmt.Options = []tree.OptionElem{{Name: tree.FormatOption, Value: "json"}}
	err := writeExplainResult(
		context.Background(),
		ses,
		stmt,
		&planpb.Plan{Plan: &planpb.Plan_Query{Query: query}},
		&explain.ExplainOptions{Format: explain.EXPLAIN_FORMAT_JSON},
		"",
		nil,
	)
	require.Error(t, err)
	require.Equal(t, uint64(0), ses.GetMysqlResultSet().GetRowCount())
	require.Equal(t, uint64(0), ses.GetMysqlResultSet().GetColumnCount())
}

func TestDefaultCollationForCharsetMatchesMySQLDefaults(t *testing.T) {
	for _, tc := range []struct {
		charset string
		want    string
	}{
		{charset: "utf8mb4", want: "utf8mb4_bin"},
		{charset: " UTF8 ", want: "utf8mb4_bin"},
		{charset: "utf8mb3", want: "utf8mb3_general_ci"},
		{charset: "BINARY", want: "binary"},
		{charset: "latin1", want: "latin1_swedish_ci"},
		{charset: "ascii", want: "ascii_general_ci"},
		{charset: "ucs2", want: "ucs2_general_ci"},
		{charset: "utf16", want: "utf16_general_ci"},
		{charset: "utf32", want: "utf32_general_ci"},
		// Unknown charsets fall through the Collations table and yield no
		// collation rather than a guessed one.
		{charset: "gbk", want: ""},
		{charset: "", want: ""},
	} {
		t.Run(tc.charset, func(t *testing.T) {
			require.Equal(t, tc.want, defaultCollationForCharset(tc.charset))
		})
	}
}

func TestCollationFromCreateTableSQLTableOptions(t *testing.T) {
	ctx := context.Background()
	for _, tc := range []struct {
		name string
		sql  string
		want string
	}{
		{name: "no charset or collation keyword", sql: "CREATE TABLE t (id INT)", want: ""},
		{name: "unparsable sql", sql: "CREATE TABLE t (id INT CHARSET", want: ""},
		{name: "not a CREATE TABLE", sql: "CREATE DATABASE d DEFAULT CHARACTER SET latin1", want: ""},
		{name: "column charset is not a table option", sql: "CREATE TABLE t (a VARCHAR(10) CHARACTER SET latin1)", want: ""},
		{name: "collate wins over charset and is lowercased", sql: "CREATE TABLE t (id INT) DEFAULT CHARSET=latin1 COLLATE=LATIN1_BIN", want: "latin1_bin"},
		{name: "charset only maps to its default collation", sql: "CREATE TABLE t (id INT) DEFAULT CHARSET=ascii", want: "ascii_general_ci"},
		{name: "charset without known default", sql: "CREATE TABLE t (id INT) DEFAULT CHARSET=gbk", want: ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			require.Equal(t, tc.want, collationFromCreateTableSQL(ctx, tc.sql))
		})
	}
}
