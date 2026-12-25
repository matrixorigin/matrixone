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
	"encoding/binary"
	"math"
	"testing"

	"github.com/golang/mock/gomock"
	"github.com/stretchr/testify/require"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/config"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/defines"
	planpb "github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect/mysql"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	plan2 "github.com/matrixorigin/matrixone/pkg/sql/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/explain"
)

func TestGetExplainOptionTreeAndTraditional(t *testing.T) {
	ctx := context.Background()

	opt, err := getExplainOption(ctx, []tree.OptionElem{{Name: tree.FormatOption, Value: "tree"}})
	require.NoError(t, err)
	require.Equal(t, explain.EXPLAIN_FORMAT_TREE, opt.Format)

	opt, err = getExplainOption(ctx, []tree.OptionElem{
		{Name: tree.AnalyzeOption, Value: "NULL"},
		{Name: tree.FormatOption, Value: "TREE"},
	})
	require.NoError(t, err)
	require.True(t, opt.Analyze)
	require.Equal(t, explain.EXPLAIN_FORMAT_TREE, opt.Format)

	opt, err = getExplainOption(ctx, []tree.OptionElem{{Name: tree.FormatOption, Value: "TRADITIONAL"}})
	require.NoError(t, err)
	require.Equal(t, explain.EXPLAIN_FORMAT_TRADITIONAL, opt.Format)
	require.Equal(t, explain.EXPLAIN_FORMAT_TEXT, explainOptionFormatKind([]tree.OptionElem{{Name: tree.FormatOption, Value: `TREE"`}}))
	require.Equal(t, explain.EXPLAIN_FORMAT_TEXT, explainOptionFormatKind([]tree.OptionElem{{Name: tree.FormatOption, Value: `"TREE"`}}))

	for _, tc := range []struct {
		name    string
		options []tree.OptionElem
		code    uint16
		msg     string
	}{
		{
			name: "analyze traditional rejected",
			options: []tree.OptionElem{
				{Name: tree.AnalyzeOption, Value: "true"},
				{Name: tree.FormatOption, Value: "traditional"},
			},
			code: moerr.ErrNotSupported,
			msg:  "EXPLAIN ANALYZE FORMAT=TRADITIONAL",
		},
		{
			name: "phyplan traditional rejected",
			options: []tree.OptionElem{
				{Name: tree.PhyPlanOption, Value: "true"},
				{Name: tree.FormatOption, Value: "traditional"},
			},
			code: moerr.ErrNotSupported,
			msg:  "EXPLAIN PHYPLAN FORMAT=TRADITIONAL",
		},
		{
			name: "check traditional rejected",
			options: []tree.OptionElem{
				{Name: tree.CheckOption, Value: "[]"},
				{Name: tree.FormatOption, Value: "traditional"},
			},
			code: moerr.ErrNotSupported,
			msg:  "EXPLAIN FORMAT=TRADITIONAL does not support CHECK",
		},
		{
			name: "phyplan tree rejected",
			options: []tree.OptionElem{
				{Name: tree.PhyPlanOption, Value: "true"},
				{Name: tree.FormatOption, Value: "tree"},
			},
			code: moerr.ErrNotSupported,
			msg:  "EXPLAIN PHYPLAN FORMAT=TREE",
		},
		{
			name: "check tree rejected",
			options: []tree.OptionElem{
				{Name: tree.CheckOption, Value: "[]"},
				{Name: tree.FormatOption, Value: "tree"},
			},
			code: moerr.ErrNotSupported,
			msg:  "EXPLAIN FORMAT=TREE does not support CHECK",
		},
		{
			name: "duplicate format rejected",
			options: []tree.OptionElem{
				{Name: tree.FormatOption, Value: "tree"},
				{Name: tree.FormatOption, Value: "traditional"},
			},
			code: moerr.ErrInvalidInput,
			msg:  "duplicate explain option",
		},
		{
			name: "invalid verbose boolean with analyze tree rejected",
			options: []tree.OptionElem{
				{Name: tree.AnalyzeOption, Value: "NULL"},
				{Name: tree.FormatOption, Value: "tree"},
				{Name: tree.VerboseOption, Value: "invalid"},
			},
			code: moerr.ErrInvalidInput,
			msg:  "invalid explain option 'verbose'",
		},
		{
			name: "invalid analyze boolean rejected",
			options: []tree.OptionElem{
				{Name: tree.AnalyzeOption, Value: "invalid"},
			},
			code: moerr.ErrInvalidInput,
			msg:  "invalid explain option 'analyze'",
		},
		{
			name: "invalid phyplan boolean rejected",
			options: []tree.OptionElem{
				{Name: tree.PhyPlanOption, Value: "invalid"},
			},
			code: moerr.ErrInvalidInput,
			msg:  "invalid explain option 'phyplan'",
		},
		{
			name: "bare check option rejected",
			options: []tree.OptionElem{
				{Name: tree.CheckOption, Value: "NULL"},
			},
			code: moerr.ErrInvalidInput,
			msg:  "invalid explain option 'check'",
		},
		{
			name: "invalid check json rejected",
			options: []tree.OptionElem{
				{Name: tree.CheckOption, Value: "invalid"},
			},
			code: moerr.ErrInvalidInput,
			msg:  "invalid explain option 'check'",
		},
		{
			name: "malformed trailing quote format rejected",
			options: []tree.OptionElem{
				{Name: tree.AnalyzeOption, Value: "NULL"},
				{Name: tree.FormatOption, Value: `TREE"`},
			},
			code: moerr.ErrInvalidInput,
			msg:  "invalid explain option 'format'",
		},
		{
			name: "malformed leading quote format rejected",
			options: []tree.OptionElem{
				{Name: tree.FormatOption, Value: `"TREE`},
			},
			code: moerr.ErrInvalidInput,
			msg:  "invalid explain option 'format'",
		},
		{
			name: "malformed balanced embedded quote format rejected",
			options: []tree.OptionElem{
				{Name: tree.FormatOption, Value: `"TREE"`},
			},
			code: moerr.ErrInvalidInput,
			msg:  "invalid explain option 'format'",
		},
		{
			name: "malformed repeated quote format rejected",
			options: []tree.OptionElem{
				{Name: tree.FormatOption, Value: `""TREE""`},
			},
			code: moerr.ErrInvalidInput,
			msg:  "invalid explain option 'format'",
		},
		{
			name: "malformed trailing quote analyze true rejected",
			options: []tree.OptionElem{
				{Name: tree.AnalyzeOption, Value: `TRUE"`},
				{Name: tree.FormatOption, Value: "TREE"},
			},
			code: moerr.ErrInvalidInput,
			msg:  "invalid explain option 'analyze'",
		},
		{
			name: "malformed trailing quote analyze false rejected",
			options: []tree.OptionElem{
				{Name: tree.AnalyzeOption, Value: `FALSE"`},
				{Name: tree.FormatOption, Value: "TREE"},
			},
			code: moerr.ErrInvalidInput,
			msg:  "invalid explain option 'analyze'",
		},
		{
			name: "malformed trailing quote verbose true rejected",
			options: []tree.OptionElem{
				{Name: tree.VerboseOption, Value: `TRUE"`},
			},
			code: moerr.ErrInvalidInput,
			msg:  "invalid explain option 'verbose'",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, err := getExplainOption(ctx, tc.options)
			require.Nil(t, got)
			require.True(t, moerr.IsMoErrCode(err, tc.code), "got %v", err)
			require.ErrorContains(t, err, tc.msg)
		})
	}
}

func TestWriteExplainResultTreeAndTraditional(t *testing.T) {
	ctx := context.Background()
	tablelessQuery := &planpb.Query{
		StmtType: planpb.Query_SELECT,
		Nodes: []*planpb.Node{
			{NodeId: 0, NodeType: planpb.Node_VALUE_SCAN},
			{NodeId: 1, NodeType: planpb.Node_PROJECT, Children: []int32{0}},
		},
		Steps: []int32{1},
	}

	t.Run("FORMAT=TREE writes single EXPLAIN column and one row", func(t *testing.T) {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()
		ses := newTestSession(t, ctrl)

		stmt := tree.NewExplainStmt(&tree.Select{}, "tree")
		stmt.Options = []tree.OptionElem{{Name: tree.FormatOption, Value: "tree"}}
		err := writeExplainResult(
			ctx, ses, stmt,
			&planpb.Plan{Plan: &planpb.Plan_Query{Query: tablelessQuery}},
			&explain.ExplainOptions{Format: explain.EXPLAIN_FORMAT_TREE},
			"", nil,
		)
		require.NoError(t, err)
		mrs := ses.GetMysqlResultSet()
		require.Equal(t, uint64(1), mrs.GetColumnCount())
		require.Equal(t, uint64(1), mrs.GetRowCount())
		col, err := mrs.GetColumn(ctx, 0)
		require.NoError(t, err)
		mc := col.(*MysqlColumn)
		require.Equal(t, "EXPLAIN", mc.Name())
		require.Equal(t, defines.MYSQL_TYPE_VAR_STRING, mc.ColumnType())
		require.Equal(t, uint32(math.MaxUint32), mc.Length())
		val, err := mrs.GetString(ctx, 0, 0)
		require.NoError(t, err)
		require.Contains(t, val, "-> Project")
		require.Contains(t, val, "-> Values Scan")
	})

	t.Run("FORMAT=TRADITIONAL writes 12 MySQL columns with NULL preservation", func(t *testing.T) {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()
		ses := newTestSession(t, ctrl)

		stmt := tree.NewExplainStmt(&tree.Select{}, "traditional")
		stmt.Options = []tree.OptionElem{{Name: tree.FormatOption, Value: "traditional"}}
		err := writeExplainResult(
			ctx, ses, stmt,
			&planpb.Plan{Plan: &planpb.Plan_Query{Query: tablelessQuery}},
			&explain.ExplainOptions{Format: explain.EXPLAIN_FORMAT_TRADITIONAL},
			"", nil,
		)
		require.NoError(t, err)
		mrs := ses.GetMysqlResultSet()
		wantNames := []string{
			"id", "select_type", "table", "partitions", "type",
			"possible_keys", "key", "key_len", "ref", "rows", "filtered", "Extra",
		}
		wantTypes := []defines.MysqlType{
			defines.MYSQL_TYPE_LONGLONG,
			defines.MYSQL_TYPE_VAR_STRING,
			defines.MYSQL_TYPE_VAR_STRING,
			defines.MYSQL_TYPE_VAR_STRING,
			defines.MYSQL_TYPE_VAR_STRING,
			defines.MYSQL_TYPE_VAR_STRING,
			defines.MYSQL_TYPE_VAR_STRING,
			defines.MYSQL_TYPE_VAR_STRING,
			defines.MYSQL_TYPE_VAR_STRING,
			defines.MYSQL_TYPE_LONGLONG,
			defines.MYSQL_TYPE_DOUBLE,
			defines.MYSQL_TYPE_VAR_STRING,
		}
		require.Equal(t, uint64(12), mrs.GetColumnCount())
		require.Equal(t, uint64(1), mrs.GetRowCount())
		for i, name := range wantNames {
			col, err := mrs.GetColumn(ctx, uint64(i))
			require.NoError(t, err)
			mc := col.(*MysqlColumn)
			require.Equal(t, name, mc.Name())
			require.Equal(t, wantTypes[i], mc.ColumnType())
			if name == "select_type" {
				require.NotZero(t, mc.Flag()&uint16(defines.NOT_NULL_FLAG))
			}
		}

		idVal, err := mrs.GetInt64(ctx, 0, 0)
		require.NoError(t, err)
		require.Equal(t, int64(1), idVal)
		stVal, err := mrs.GetString(ctx, 0, 1)
		require.NoError(t, err)
		require.Equal(t, "SIMPLE", stVal)
		for colIdx := uint64(2); colIdx <= 10; colIdx++ {
			isNull, err := mrs.ColumnIsNull(ctx, 0, colIdx)
			require.NoError(t, err)
			require.True(t, isNull, "col %d should be NULL for SELECT 1", colIdx)
		}
		extraVal, err := mrs.GetString(ctx, 0, 11)
		require.NoError(t, err)
		require.Equal(t, "No tables used", extraVal)
	})

	t.Run("default TEXT EXPLAIN keeps TP QUERY PLAN column", func(t *testing.T) {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()
		ses := newTestSession(t, ctrl)

		stmt := tree.NewExplainStmt(&tree.Select{}, "text")
		err := writeExplainResult(
			ctx, ses, stmt,
			&planpb.Plan{Plan: &planpb.Plan_Query{Query: tablelessQuery}},
			&explain.ExplainOptions{Format: explain.EXPLAIN_FORMAT_TEXT},
			"", nil,
		)
		require.NoError(t, err)
		mrs := ses.GetMysqlResultSet()
		require.Equal(t, uint64(1), mrs.GetColumnCount())
		col, err := mrs.GetColumn(ctx, 0)
		require.NoError(t, err)
		require.Equal(t, plan2.GetPlanTitle(tablelessQuery, false), col.(*MysqlColumn).Name())
		require.Equal(t, uint64(2), mrs.GetRowCount())
	})
}

func TestSendPrepareResponseAndBinaryRowsForExplainTreeAndTraditional(t *testing.T) {
	ctx := context.Background()
	sv, err := getSystemVariables("test/system_vars_config.toml")
	require.NoError(t, err)
	pu := config.NewParameterUnit(sv, nil, nil, nil)
	pu.SV.SkipCheckUser = true
	pu.SV.KillRountinesInterval = 0
	setPu("", pu)
	setSessionAlloc("", NewLeakCheckAllocator())

	t.Run("COM_STMT_PREPARE FORMAT=TREE and ANALYZE FORMAT=TREE", func(t *testing.T) {
		for _, sql := range []string{
			"explain format=tree select ?",
			"explain analyze format=tree select ?",
		} {
			conn := &prepareResponseCaptureConn{}
			ioses, err := NewIOSession(conn, pu, "")
			require.NoError(t, err)
			proto := NewMysqlClientProtocol("", 0, ioses, 1024, sv)
			proto.capability &^= CLIENT_DEPRECATE_EOF
			proto.SetSession(&Session{feSessionImpl: feSessionImpl{txnHandler: &TxnHandler{}}})

			prepare := tree.NewPrepareString(tree.Identifier(getPrepareStmtName(301)), sql)
			stmts, err := mysql.Parse(ctx, prepare.Sql, 1)
			require.NoError(t, err)
			preparePlan, err := buildPlan(ctx, nil, plan2.NewEmptyCompilerContext(), prepare)
			require.NoError(t, err)
			// Inject an inner ResultOrigin to ensure EXPLAIN does not inherit it.
			preparePlan.GetDcl().GetPrepare().GetPlan().GetQuery().ResultOrigins = []planpb.ResultColumnOrigin{
				{Schema: "appdb", Table: "secret_tbl", Column: "secret_col", TypeId: int32(types.T_enum)},
			}
			prepareStmt := &PrepareStmt{
				Name:        preparePlan.GetDcl().GetPrepare().GetName(),
				PreparePlan: preparePlan,
				PrepareStmt: stmts[0],
			}
			defer prepareStmt.Close()

			require.NoError(t, proto.SendPrepareResponse(ctx, prepareStmt))
			packets := splitProtocolPackets(t, conn.writes)
			require.Len(t, packets, 5)
			require.Equal(t, uint16(1), binary.LittleEndian.Uint16(packets[0][5:]))
			require.Equal(t, uint16(1), binary.LittleEndian.Uint16(packets[0][7:]))

			col := parsePrepareColumnDefinition(t, packets[3])
			require.Equal(t, "EXPLAIN", col.name)
			require.Equal(t, defines.MYSQL_TYPE_VAR_STRING, col.typ)
		}
	})

	t.Run("COM_STMT_PREPARE FORMAT=TRADITIONAL returns 12 column definitions", func(t *testing.T) {
		conn := &prepareResponseCaptureConn{}
		ioses, err := NewIOSession(conn, pu, "")
		require.NoError(t, err)
		proto := NewMysqlClientProtocol("", 0, ioses, 1024, sv)
		proto.capability &^= CLIENT_DEPRECATE_EOF
		proto.SetSession(&Session{feSessionImpl: feSessionImpl{txnHandler: &TxnHandler{}}})

		prepare := tree.NewPrepareString(tree.Identifier(getPrepareStmtName(302)), "explain format=traditional select ?")
		stmts, err := mysql.Parse(ctx, prepare.Sql, 1)
		require.NoError(t, err)
		preparePlan, err := buildPlan(ctx, nil, plan2.NewEmptyCompilerContext(), prepare)
		require.NoError(t, err)
		preparePlan.GetDcl().GetPrepare().GetPlan().GetQuery().ResultOrigins = []planpb.ResultColumnOrigin{
			{Schema: "appdb", Table: "secret_tbl", Column: "secret_col", TypeId: int32(types.T_enum)},
		}
		prepareStmt := &PrepareStmt{
			Name:        preparePlan.GetDcl().GetPrepare().GetName(),
			PreparePlan: preparePlan,
			PrepareStmt: stmts[0],
		}
		defer prepareStmt.Close()

		require.NoError(t, proto.SendPrepareResponse(ctx, prepareStmt))
		packets := splitProtocolPackets(t, conn.writes)
		// OK + 1 param + EOF + 12 col defs + EOF = 16 packets.
		require.Len(t, packets, 16)
		require.Equal(t, uint16(12), binary.LittleEndian.Uint16(packets[0][5:]))
		require.Equal(t, uint16(1), binary.LittleEndian.Uint16(packets[0][7:]))

		wantNames := []string{
			"id", "select_type", "table", "partitions", "type",
			"possible_keys", "key", "key_len", "ref", "rows", "filtered", "Extra",
		}
		wantTypes := []defines.MysqlType{
			defines.MYSQL_TYPE_LONGLONG,
			defines.MYSQL_TYPE_VAR_STRING,
			defines.MYSQL_TYPE_VAR_STRING,
			defines.MYSQL_TYPE_VAR_STRING,
			defines.MYSQL_TYPE_VAR_STRING,
			defines.MYSQL_TYPE_VAR_STRING,
			defines.MYSQL_TYPE_VAR_STRING,
			defines.MYSQL_TYPE_VAR_STRING,
			defines.MYSQL_TYPE_VAR_STRING,
			defines.MYSQL_TYPE_LONGLONG,
			defines.MYSQL_TYPE_DOUBLE,
			defines.MYSQL_TYPE_VAR_STRING,
		}
		for i, wantName := range wantNames {
			col := parsePrepareColumnDefinition(t, packets[3+i])
			require.Equal(t, wantName, col.name)
			require.Equal(t, wantTypes[i], col.typ)
		}
	})

	t.Run("sendResultSet encodes binary rows for COM_STMT_EXECUTE", func(t *testing.T) {
		conn := &prepareResponseCaptureConn{}
		ioses, err := NewIOSession(conn, pu, "")
		require.NoError(t, err)
		proto := NewMysqlClientProtocol("", 0, ioses, 1024, sv)
		proto.capability |= CLIENT_DEPRECATE_EOF
		ses := &Session{feSessionImpl: feSessionImpl{txnHandler: &TxnHandler{}}}
		ses.SetCmd(COM_STMT_EXECUTE)
		proto.SetSession(ses)

		mrs := &MysqlResultSet{}
		for _, def := range explainTraditionalColDefs() {
			col, err := colDef2MysqlColumn(ctx, def)
			require.NoError(t, err)
			mrs.AddColumn(col)
		}
		id := int64(1)
		extra := "No tables used"
		row := explain.ExplainTraditionalRow{ID: &id, SelectType: "SIMPLE", Extra: &extra}
		mrs.AddRow(row.ToValues())

		require.NoError(t, proto.sendResultSet(ctx, mrs, int(COM_STMT_EXECUTE), 0, 0))
		packets := splitProtocolPackets(t, conn.writes)
		// col_count (1) + 12 col defs + 1 binary row + OK_EOF = 15 packets.
		require.Len(t, packets, 15)
		binRow := packets[13]
		// splitProtocolPackets strips the 4-byte packet header, so payload layout is:
		// [0x00 header][2-byte NULL bitmap][8-byte int64 id][lenenc "SIMPLE"][lenenc "No tables used"]
		require.Greater(t, len(binRow), 1+2+8+7)
		require.Equal(t, byte(0x00), binRow[0], "binary resultset row must start with 0x00 header")
		require.Equal(t, uint64(1), binary.LittleEndian.Uint64(binRow[3:11]))
		require.Equal(t, byte(len("SIMPLE")), binRow[11])
		require.Equal(t, "SIMPLE", string(binRow[12:12+len("SIMPLE")]))

		// Text row path (COM_QUERY) keeps ProtocolText rows.
		conn.writes = nil
		ses.SetCmd(COM_QUERY)
		require.NoError(t, proto.sendResultSet(ctx, mrs, int(COM_QUERY), 0, 0))
		textPackets := splitProtocolPackets(t, conn.writes)
		require.Len(t, textPackets, 15)
		require.Equal(t, byte(1), textPackets[13][0])
		require.Equal(t, byte('1'), textPackets[13][1])

		// Binary row encoding error sends ERR packet and returns the error.
		badMrs := &MysqlResultSet{}
		idCol, err := colDef2MysqlColumn(ctx, explainTraditionalColDefs()[0])
		require.NoError(t, err)
		badMrs.AddColumn(idCol)
		badMrs.AddRow([]any{"not-an-integer"})
		conn.writes = nil
		ses.SetCmd(COM_STMT_EXECUTE)
		require.Error(t, proto.sendResultSet(ctx, badMrs, int(COM_STMT_EXECUTE), 0, 0))
	})

	t.Run("getPreparedResultColumnsFor handles phyplan tree and traditional", func(t *testing.T) {
		preparedQuery := &planpb.Plan{Plan: &planpb.Plan_Query{Query: &planpb.Query{}}}
		phyTree := tree.NewExplainPhyPlan(&tree.Select{}, "tree")
		phyTree.Options = []tree.OptionElem{{Name: tree.FormatOption, Value: "tree"}}
		cols := getPreparedResultColumnsFor(phyTree, preparedQuery, false)
		require.Len(t, cols, 1)
		require.Equal(t, "EXPLAIN", cols[0].Name)

		phyTrad := tree.NewExplainPhyPlan(&tree.Select{}, "traditional")
		phyTrad.Options = []tree.OptionElem{{Name: tree.FormatOption, Value: "traditional"}}
		cols = getPreparedResultColumnsFor(phyTrad, preparedQuery, false)
		require.Len(t, cols, 12)
		require.Equal(t, "id", cols[0].Name)
		require.Equal(t, "Extra", cols[11].Name)
	})

	t.Run("respPrebuildResultRow selects COM_STMT_EXECUTE for binary execute", func(t *testing.T) {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()
		ses := newTestSession(t, ctrl)
		w := &captureResponseWriter{testMysqlWriter: &testMysqlWriter{}}
		resper := NewMysqlResp(w)
		execCtx := &ExecCtx{
			reqCtx:     ctx,
			ses:        ses,
			isLastStmt: true,
			input:      &UserInput{isBinaryProtExecute: true},
		}
		require.NoError(t, resper.respPrebuildResultRow(ses, execCtx))
		require.Equal(t, int(COM_STMT_EXECUTE), w.capturedCmd)

		execCtx.input.isBinaryProtExecute = false
		require.NoError(t, resper.respPrebuildResultRow(ses, execCtx))
		require.Equal(t, int(COM_QUERY), w.capturedCmd)
	})

	t.Run("preparedResultOriginsQuery returns nil for all explain kinds", func(t *testing.T) {
		prepPlan := &planpb.Plan{
			Plan: &planpb.Plan_Dcl{
				Dcl: &planpb.DataControl{
					Control: &planpb.DataControl_Prepare{
						Prepare: &planpb.Prepare{
							Plan: &planpb.Plan{
								Plan: &planpb.Plan_Query{Query: &planpb.Query{}},
							},
						},
					},
				},
			},
		}
		require.Nil(t, preparedResultOriginsQuery(&tree.ExplainStmt{}, prepPlan))
		require.Nil(t, preparedResultOriginsQuery(&tree.ExplainAnalyze{}, prepPlan))
		require.Nil(t, preparedResultOriginsQuery(&tree.ExplainPhyPlan{}, prepPlan))
		require.NotNil(t, preparedResultOriginsQuery(&tree.Select{}, prepPlan))
		require.Nil(t, preparedResultOriginsQuery(&tree.Select{}, nil))
	})

	t.Run("executeResultRowStmt rejects malformed EXPLAIN ANALYZE/PHYPLAN options before running", func(t *testing.T) {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()
		ses := newTestSession(t, ctrl)

		badAnalyze := tree.NewExplainAnalyze(&tree.Select{}, "tree")
		badAnalyze.Options = []tree.OptionElem{
			{Name: tree.AnalyzeOption, Value: "NULL"},
			{Name: tree.FormatOption, Value: "TREE"},
			{Name: tree.VerboseOption, Value: "invalid"},
		}
		var err error
		require.NotPanics(t, func() {
			err = executeResultRowStmt(ses, &ExecCtx{reqCtx: ctx, stmt: badAnalyze})
		})
		require.True(t, moerr.IsMoErrCode(err, moerr.ErrInvalidInput), "got %v", err)

		badPhy := tree.NewExplainPhyPlan(&tree.Select{}, "tree")
		badPhy.Options = []tree.OptionElem{
			{Name: tree.PhyPlanOption, Value: "NULL"},
			{Name: tree.FormatOption, Value: "TREE"},
		}
		require.NotPanics(t, func() {
			err = executeResultRowStmt(ses, &ExecCtx{reqCtx: ctx, stmt: badPhy})
		})
		require.True(t, moerr.IsMoErrCode(err, moerr.ErrNotSupported), "got %v", err)
	})
}

type captureResponseWriter struct {
	*testMysqlWriter
	capturedCmd int
}

func (w *captureResponseWriter) WriteResponse(_ context.Context, resp *Response) error {
	w.capturedCmd = resp.cmd
	return nil
}
