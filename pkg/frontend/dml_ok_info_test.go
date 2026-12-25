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
	"bytes"
	"context"
	"encoding/binary"
	"math"
	"testing"

	"github.com/golang/mock/gomock"
	"github.com/matrixorigin/matrixone/pkg/defines"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect/mysql"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	"github.com/matrixorigin/matrixone/pkg/util"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
	"github.com/stretchr/testify/require"
)

func TestDMLInfoOKPacket(t *testing.T) {
	ses := newSes(gomock.NewController(t))
	defer ses.Close()
	ioSession, err := NewIOSession(&prepareResponseCaptureConn{}, getPu(""), "")
	require.NoError(t, err)
	proto := NewMysqlClientProtocol("", 42, ioSession, 1024, getPu("").SV)
	proto.SetSession(ses)
	odkuResult := func(foundRows bool) util.RunResult {
		var result util.RunResult
		result.SetODKURows(util.ODKURows{Records: 3, Changed: 2, Unchanged: 1}, foundRows)
		return result
	}
	for _, tc := range []struct {
		sql      string
		result   util.RunResult
		warnings uint16
		want     string
	}{
		{"insert into t values (1)", util.RunResult{AffectRows: 1}, 0, ""},
		{"insert into t values (1),(2)", util.RunResult{AffectRows: 2}, 0, "Records: 2  Duplicates: 0  Warnings: 0"},
		{"insert into t select 1", util.RunResult{AffectRows: 1}, 0, "Records: 1  Duplicates: 0  Warnings: 0"},
		{"insert into t select 1 where false", util.RunResult{}, 0, "Records: 0  Duplicates: 0  Warnings: 0"},
		{"insert ignore into t values (1),(1)", util.RunResult{AffectRows: 1}, 1, "Records: 2  Duplicates: 1  Warnings: 1"},
		{"insert into t values (1),(1),(1) on duplicate key update i=i+1", odkuResult(false), 0, "Records: 3  Duplicates: 2  Warnings: 0"},
		{"insert into t values (1),(1),(1) on duplicate key update i=i+2", odkuResult(true), 0, "Records: 3  Duplicates: 3  Warnings: 0"},
		{"insert into t select i from s on duplicate key update i=i+1", odkuResult(false), 0, "Records: 3  Duplicates: 2  Warnings: 0"},
		{"insert into t select i from s on duplicate key update i=i+2", odkuResult(true), 0, "Records: 3  Duplicates: 2  Warnings: 0"},
		{"replace into t values (1)", util.RunResult{AffectRows: 2}, 0, ""},
		{"replace into t values (1),(2)", util.RunResult{AffectRows: 2}, 0, "Records: 2  Duplicates: 0  Warnings: 0"},
		{"replace into t values (1),(2)", util.RunResult{AffectRows: 3}, 0, "Records: 2  Duplicates: 1  Warnings: 0"},
		{"update t set i=2", util.RunResult{AffectRows: 1, Update: &util.UpdateRows{Matched: 2, Changed: 1}}, 0, "Rows matched: 2  Changed: 1  Warnings: 0"},
		{"update t set i=i", util.RunResult{AffectRows: 2, Update: &util.UpdateRows{Matched: 2}}, 3, "Rows matched: 2  Changed: 0  Warnings: 3"},
		{"update a join s on a.id=s.id set a.b=s.b", util.RunResult{AffectRows: 1, Update: &util.UpdateRows{Matched: 4, Changed: 1}}, 0, "Rows matched: 4  Changed: 1  Warnings: 0"},
		{"update a, s set a.b=s.b where a.id=s.id", util.RunResult{AffectRows: 0, Update: &util.UpdateRows{Matched: 2, Changed: 0}}, 0, "Rows matched: 2  Changed: 0  Warnings: 0"},
		{"update t set i=0 where false", util.RunResult{}, 0, "Rows matched: 0  Changed: 0  Warnings: 0"},
		{"delete from t", util.RunResult{AffectRows: 1}, 0, ""},
	} {
		t.Run(tc.sql, func(t *testing.T) {
			stmt, err := mysql.ParseOne(context.Background(), tc.sql, 1)
			require.NoError(t, err)
			defer stmt.Free()
			got := dmlOKInfo(stmt, &tc.result, uint64(tc.warnings))
			require.Equal(t, tc.want, got)
			for _, cap := range []uint32{CLIENT_PROTOCOL_41, CLIENT_PROTOCOL_41 | CLIENT_SESSION_TRACK} {
				proto.capability = cap
				packet := proto.makeOKPayload(tc.result.AffectRows, 7, 0, tc.warnings, got)[HeaderOffset:]
				require.Equal(t, byte(tc.result.AffectRows), packet[1])
				require.Equal(t, byte(7), packet[2])
				require.Equal(t, byte(tc.warnings), packet[5])
				if got != "" {
					require.Equal(t, append([]byte{byte(len(tc.want))}, tc.want...), packet[7:])
				} else {
					require.Empty(t, string(bytes.Trim(packet[7:], "\x00")))
				}
			}
		})
	}
}

func TestDMLInfoOKPacketWithUncappedWarnings(t *testing.T) {
	ses := newSes(gomock.NewController(t))
	defer ses.Close()
	wire := &prepareResponseCaptureConn{}
	ioSession, err := NewIOSession(wire, getPu(""), "")
	require.NoError(t, err)
	defer func() { _ = ioSession.Close() }()
	proto := NewMysqlClientProtocol("", 42, ioSession, 1024, getPu("").SV)
	proto.SetSession(ses)
	proto.capability = CLIENT_PROTOCOL_41

	ctx := t.Context()
	stmt, err := mysql.ParseOne(ctx, "update a join s on a.id = s.id set a.b = s.b", 1)
	require.NoError(t, err)
	defer stmt.Free()
	const warningTotal = 100000
	ses.errInfo.total = warningTotal
	proc := &process.Process{Base: &process.BaseProcess{}}
	proc.InitSeq(nil, "")
	execCtx := &ExecCtx{
		reqCtx:     ctx,
		stmt:       stmt,
		proc:       proc,
		runResult:  &util.RunResult{AffectRows: 1, Update: &util.UpdateRows{Matched: 4, Changed: 1}},
		isLastStmt: true,
	}
	require.NoError(t, NewMysqlResp(proto).respStatus(ses, execCtx))

	packets := splitProtocolPackets(t, wire.writes)
	require.Len(t, packets, 1)
	payload := packets[0]
	const info = "Rows matched: 4  Changed: 1  Warnings: 100000"
	require.Len(t, payload, 8+len(info))
	require.EqualValues(t, 1, payload[1])
	require.EqualValues(t, math.MaxUint16, binary.LittleEndian.Uint16(payload[5:7]))
	require.EqualValues(t, len(info), payload[7])
	require.Equal(t, info, string(payload[8:]))
}

func TestClientUpdateCounts(t *testing.T) {
	ses := newSes(gomock.NewController(t))
	defer ses.Close()
	tcc := ses.GetTxnCompileCtx()
	ctx := t.Context()

	tcc.SetExecCtx(&ExecCtx{reqCtx: ctx, ses: ses, stmt: &tree.Update{}})
	require.False(t, tcc.ClientUpdateCounts(), "changed-row counting is opt-in")
	require.NoError(t, ses.SetSessionSysVar(ctx, "mo_update_changed_rows", int8(1)))
	require.True(t, tcc.ClientUpdateCounts())

	for _, stmt := range []tree.Statement{
		&tree.ExplainStmt{},
		&tree.ExplainAnalyze{},
		&tree.ExplainPhyPlan{},
	} {
		tcc.SetExecCtx(&ExecCtx{reqCtx: ctx, ses: ses, stmt: stmt})
		require.False(t, tcc.ClientUpdateCounts())
	}

	tcc.SetExecCtx(&ExecCtx{reqCtx: context.WithValue(ctx, defines.InternalExecutorKey{}, true), ses: ses, stmt: &tree.Update{}})
	require.False(t, tcc.ClientUpdateCounts())

	ses.isInternal = true
	tcc.SetExecCtx(&ExecCtx{reqCtx: ctx, ses: ses, stmt: &tree.Update{}})
	require.False(t, tcc.ClientUpdateCounts())
}
