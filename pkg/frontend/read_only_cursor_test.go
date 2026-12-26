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
	"encoding/binary"
	"errors"
	"testing"

	"github.com/golang/mock/gomock"
	"github.com/stretchr/testify/require"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/defines"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/perfcounter"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
)

type cursorProtocolRecorder struct {
	returningProtocolRecorder
	rows   []int64
	status uint16
	endErr error
}

func (r *cursorProtocolRecorder) Write(_ *ExecCtx, _ *perfcounter.CounterSet, b *batch.Batch) error {
	if r.writeErr != nil {
		return r.writeErr
	}
	r.rows = append(r.rows, vector.MustFixedColWithTypeCheck[int64](b.Vecs[0])...)
	return nil
}

func (r *cursorProtocolRecorder) WriteEOFOrOK(_ uint16, status uint16) error {
	r.status = status
	return r.endErr
}

func TestReadOnlyCursorFetchWindows(t *testing.T) {
	ses := newTestSession(t, gomock.NewController(t))
	defer ses.Close()
	var events []string
	rec := &cursorProtocolRecorder{}
	rec.events = &events
	resp := NewMysqlResp(rec)
	original := ses.ReplaceResponser(resp)
	defer ses.ReplaceResponser(original)
	c := &readOnlyCursor{ses: ses}
	stmt := &PrepareStmt{Name: getPrepareStmtName(7), cursor: c}
	require.NoError(t, ses.SetPrepareStmt(t.Context(), stmt.Name, stmt))
	ec := &ExecCtx{reqCtx: t.Context(), ses: ses, proc: ses.GetProc(), cursor: c, stmt: &tree.Select{}, isLastStmt: true}
	column := &MysqlColumn{}
	require.NoError(t, resp.RespPreMeta(ec, []any{column}))
	require.Equal(t, []string{"column-count:1", "column"}, events)
	for _, rows := range [][]int64{{11, 12}, {13, 14, 15}} {
		b := returningTestBatch(t, ses, rows...)
		err := resp.RespResult(ec, nil, b)
		b.Clean(ses.GetMemPool())
		require.NoError(t, err)
	}
	require.NoError(t, resp.RespResult(ec, nil, nil))
	require.NoError(t, resp.respStreamResultRow(ses, ec))
	require.True(t, c.open)
	require.NotZero(t, rec.status&SERVER_STATUS_CURSOR_EXISTS)
	require.Empty(t, rec.rows)
	require.Positive(t, ses.cursorBytes.Load())
	// A later request must not replace the cursor's column metadata.
	ses.GetMysqlResultSet().Columns[0] = &MysqlColumn{}
	require.Same(t, column, c.columns[0])
	fetch := func(n uint32) *Response {
		t.Helper()
		payload := binary.LittleEndian.AppendUint32(nil, 7)
		payload = binary.LittleEndian.AppendUint32(payload, n)
		reqCtx := &ExecCtx{reqCtx: t.Context(), ses: ses, proc: ses.GetProc()}
		reply, err := ExecRequest(ses, reqCtx, &Request{cmd: COM_STMT_FETCH, data: payload})
		require.NoError(t, err)
		require.Nil(t, reqCtx.cursor)
		require.Equal(t, CommandType(COM_STMT_FETCH), ses.GetCmd())
		return reply
	}
	require.Nil(t, fetch(1))
	require.Equal(t, []int64{11}, rec.rows)
	require.NotZero(t, rec.status&SERVER_STATUS_CURSOR_EXISTS)
	require.Nil(t, fetch(3))
	require.Equal(t, []int64{11, 12, 13, 14}, rec.rows)
	require.Len(t, c.batches, 1)
	require.Nil(t, fetch(10))
	require.Equal(t, []int64{11, 12, 13, 14, 15}, rec.rows)
	require.NotZero(t, rec.status&SERVER_STATUS_LAST_ROW_SENT)
	require.Zero(t, rec.status&SERVER_STATUS_CURSOR_EXISTS)
	require.Nil(t, stmt.cursor)
	require.Zero(t, ses.cursorBytes.Load())
	reply := fetch(1)
	require.NotNil(t, reply)
	require.Equal(t, ErrorResponse, reply.category)
}

func TestReadOnlyCursorFetchAfterShowTableStatus(t *testing.T) {
	ses := newTestSession(t, gomock.NewController(t))
	defer ses.Close()
	wire := &prepareResponseCaptureConn{}
	conn, err := NewIOSession(wire, getPu(""), "")
	require.NoError(t, err)
	defer conn.Close()
	proto := NewMysqlClientProtocol("", 42, conn, 1024, getPu("").SV)
	proto.SetSession(ses)
	proto.capability = CLIENT_PROTOCOL_41
	original := ses.ReplaceResponser(NewMysqlResp(proto))
	defer ses.ReplaceResponser(original)

	col := &MysqlColumn{}
	col.SetColumnType(defines.MYSQL_TYPE_LONGLONG)
	c := &readOnlyCursor{ses: ses, columns: []Column{col}, open: true}
	stmt := &PrepareStmt{Name: getPrepareStmtName(7), cursor: c}
	require.NoError(t, ses.SetPrepareStmt(t.Context(), stmt.Name, stmt))
	defer stmt.closeCursor()
	b := returningTestBatch(t, ses, 1, 2, 3, 4, 5)
	defer b.Clean(ses.GetMemPool())
	require.NoError(t, c.append(b))
	ec := &ExecCtx{reqCtx: t.Context(), ses: ses, proc: ses.GetProc()}
	fetch := func(status uint16, ids ...uint64) {
		t.Helper()
		wire.writes = nil
		payload := binary.LittleEndian.AppendUint32(nil, 7)
		payload = binary.LittleEndian.AppendUint32(payload, uint32(len(ids)))
		reply, err := ExecRequest(ses, ec, &Request{cmd: COM_STMT_FETCH, data: payload})
		require.NoError(t, err)
		require.Nil(t, reply)
		packets := splitProtocolPackets(t, wire.writes)
		require.Len(t, packets, len(ids)+1)
		for i, id := range ids {
			require.Equal(t, binary.LittleEndian.AppendUint64([]byte{0, 0}, id), packets[i])
		}
		eof := packets[len(ids)]
		require.Len(t, eof, 5)
		require.Equal(t, byte(0xfe), eof[0])
		require.Equal(t, status, binary.LittleEndian.Uint16(eof[3:])&(SERVER_STATUS_CURSOR_EXISTS|SERVER_STATUS_LAST_ROW_SENT))
	}
	fetch(SERVER_STATUS_CURSOR_EXISTS, 1, 2)

	// SHOW consumes its buffered rows but leaves the session mode set.
	ses.SetCmd(COM_QUERY)
	ses.SetShowStmtType(ShowTableStatus)
	ses.SetMysqlResultSet(&MysqlResultSet{Columns: []Column{col}})
	show := returningTestBatch(t, ses, 99)
	defer show.Clean(ses.GetMemPool())
	require.NoError(t, proto.Write(ec, nil, show))
	require.Len(t, ses.GetData(), 1)
	ses.SetData(nil)

	fetch(SERVER_STATUS_LAST_ROW_SENT, 3, 4, 5)
	require.Empty(t, ses.GetData())
	require.Nil(t, stmt.cursor)
	require.Zero(t, ses.cursorBytes.Load())
}

func TestReadOnlyCursorReusesConsumedBatchBudget(t *testing.T) {
	ses := newTestSession(t, gomock.NewController(t))
	defer ses.Close()
	rec := &cursorProtocolRecorder{}
	original := ses.ReplaceResponser(NewMysqlResp(rec))
	defer ses.ReplaceResponser(original)
	first := &readOnlyCursor{ses: ses, open: true}
	stmt := &PrepareStmt{Name: getPrepareStmtName(9), cursor: first}
	require.NoError(t, ses.SetPrepareStmt(t.Context(), stmt.Name, stmt))
	defer stmt.closeCursor()
	second := &readOnlyCursor{ses: ses}
	defer second.release()
	b := returningTestBatch(t, ses, 1, 2)
	defer b.Clean(ses.GetMemPool())
	require.NoError(t, first.append(b))
	charge := ses.cursorBytes.Load()
	require.NoError(t, first.append(b))
	// Other cursors occupy the rest of the session budget.
	other := int64(maxSessionCursorBytes) - 2*charge
	ses.cursorBytes.Add(other)
	defer ses.cursorBytes.Add(-other)
	ec := &ExecCtx{reqCtx: t.Context(), ses: ses, proc: ses.GetProc()}
	fetchOne := []byte{9, 0, 0, 0, 1, 0, 0, 0}
	require.NoError(t, fetchPreparedRows(ses, ec, fetchOne))
	require.ErrorContains(t, second.append(b), "session limit")
	require.NoError(t, fetchPreparedRows(ses, ec, fetchOne))
	require.NotZero(t, rec.status&SERVER_STATUS_CURSOR_EXISTS)
	require.NoError(t, second.append(b))
	require.Equal(t, int64(maxSessionCursorBytes), ses.cursorBytes.Load())
	stmt.closeCursor()
	require.Equal(t, other+charge, ses.cursorBytes.Load())
	second.release()
	require.Equal(t, other, ses.cursorBytes.Load())
}

func TestReadOnlyCursorBudgetAndCleanup(t *testing.T) {
	ses := newTestSession(t, gomock.NewController(t))
	defer ses.Close()
	rec := &cursorProtocolRecorder{}
	original := ses.ReplaceResponser(NewMysqlResp(rec))
	defer ses.ReplaceResponser(original)
	stmt := &PrepareStmt{Name: getPrepareStmtName(9)}
	require.NoError(t, ses.SetPrepareStmt(t.Context(), stmt.Name, stmt))
	ec := &ExecCtx{reqCtx: t.Context(), ses: ses, proc: ses.GetProc()}
	packet := []byte{9, 0, 0, 0, 1, 0, 0, 0}
	require.ErrorContains(t, fetchPreparedRows(ses, ec, packet[:7]), "invalid COM_STMT_FETCH")
	require.Error(t, fetchPreparedRows(ses, ec, make([]byte, 8)))
	stmt.cursor = &readOnlyCursor{ses: ses, open: true}
	require.NoError(t, fetchPreparedRows(ses, ec, packet))
	require.NotZero(t, rec.status&SERVER_STATUS_LAST_ROW_SENT)
	require.Nil(t, stmt.cursor)

	b := returningTestBatch(t, ses, 1, 2)
	defer b.Clean(ses.GetMemPool())
	stmt.cursor = &readOnlyCursor{ses: ses, open: true}
	// Simulate another statement occupying all but one byte of the budget.
	ses.cursorBytes.Store(maxSessionCursorBytes - 1)
	require.ErrorContains(t, stmt.cursor.append(b), "session limit")
	require.Empty(t, stmt.cursor.batches)
	require.Equal(t, int64(maxSessionCursorBytes-1), ses.cursorBytes.Load())
	ses.cursorBytes.Store(0)
	require.NoError(t, stmt.cursor.append(b))
	rec.writeErr = errors.New("fetch write failed")
	require.ErrorIs(t, fetchPreparedRows(ses, ec, packet), rec.writeErr)
	require.Nil(t, ec.cursor)
	require.Nil(t, stmt.cursor)
	require.Zero(t, ses.cursorBytes.Load())

	stmt.cursor = &readOnlyCursor{ses: ses, open: true}
	require.NoError(t, stmt.cursor.append(b))
	stmt.Close()
	require.Nil(t, stmt.cursor)
	require.Zero(t, ses.cursorBytes.Load())
}

func TestReadOnlyCursorExecuteFailure(t *testing.T) {
	ses := newTestSession(t, gomock.NewController(t))
	defer ses.Close()
	rec := &cursorProtocolRecorder{endErr: errors.New("opening terminator failed")}
	resp := NewMysqlResp(rec)
	original := ses.ReplaceResponser(resp)
	defer ses.ReplaceResponser(original)
	stmt := &PrepareStmt{}
	ec := &ExecCtx{reqCtx: t.Context(), ses: ses, proc: ses.GetProc(), stmt: &tree.Select{}, isLastStmt: true}
	b := returningTestBatch(t, ses, 8)
	defer b.Clean(ses.GetMemPool())
	execute := func() error {
		require.NoError(t, resp.RespResult(ec, nil, b))
		return resp.respStreamResultRow(ses, ec)
	}
	err := stmt.executeWithCursor(ses, ec, execute)
	require.ErrorContains(t, err, "opening terminator failed")
	require.Nil(t, stmt.cursor)
	require.Nil(t, ec.cursor)
	require.Zero(t, ses.cursorBytes.Load())

	// Writing the terminator alone is insufficient if the statement later fails.
	rec.endErr = nil
	lateErr := errors.New("query completion failed")
	err = stmt.executeWithCursor(ses, ec, func() error {
		require.NoError(t, execute())
		require.True(t, ec.cursor.open)
		return lateErr
	})
	require.ErrorIs(t, err, lateErr)
	require.Nil(t, stmt.cursor)
	require.Nil(t, ec.cursor)
	require.Zero(t, ses.cursorBytes.Load())
}

func TestReadOnlyCursorMigrationAfterFetch(t *testing.T) {
	ses := newTestSession(t, gomock.NewController(t))
	defer ses.Close()
	rec := &cursorProtocolRecorder{}
	resp := NewMysqlResp(rec)
	original := ses.ReplaceResponser(resp)
	defer ses.ReplaceResponser(original)
	stmt := &PrepareStmt{
		Name: getPrepareStmtName(7), Sql: "select 1 union all select 2",
		PrepareStmt: &tree.Select{},
		PreparePlan: &plan.Plan{Plan: &plan.Plan_Dcl{Dcl: &plan.DataControl{Control: &plan.DataControl_Prepare{Prepare: &plan.Prepare{}}}}},
		roleRules:   &roleRuleCache{}, defaultDatabase: ses.GetDatabaseName(),
		schedulingSQLMode: sessionSQLModeForParser(ses), NativeMode: ses.sqlModeHasMatrixOneNative(),
		tempTableVersion: ses.tempTableVersion,
	}
	require.NoError(t, ses.SetPrepareStmt(t.Context(), stmt.Name, stmt))
	before, err := exportMigrationPrepares(ses)
	require.NoError(t, err)
	require.Len(t, before, 1)
	b := returningTestBatch(t, ses, 1, 2)
	defer b.Clean(ses.GetMemPool())
	ec := &ExecCtx{reqCtx: t.Context(), ses: ses, proc: ses.GetProc(), stmt: stmt.PrepareStmt, isLastStmt: true}
	require.NoError(t, stmt.executeWithCursor(ses, ec, func() error {
		require.NoError(t, resp.RespResult(ec, nil, b))
		return resp.respStreamResultRow(ses, ec)
	}))
	require.Nil(t, ec.cursor)
	packet := []byte{7, 0, 0, 0, 1, 0, 0, 0}
	require.NoError(t, fetchPreparedRows(ses, ec, packet))
	require.Equal(t, []int64{1}, rec.rows)
	_, err = exportMigrationPrepares(ses)
	require.ErrorIs(t, err, moerr.GetOkExpectedMigrationPreparedState())
	require.NoError(t, fetchPreparedRows(ses, ec, packet))
	require.Equal(t, []int64{1, 2}, rec.rows)
	after, err := exportMigrationPrepares(ses)
	require.NoError(t, err)
	require.Equal(t, before, after)
}
