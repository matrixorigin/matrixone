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
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect/mysql"
	"github.com/matrixorigin/matrixone/pkg/util"
	"github.com/stretchr/testify/require"
)

func TestDMLInfoOKPacket(t *testing.T) {
	ses := newSes(gomock.NewController(t))
	defer ses.Close()
	ioSession, err := NewIOSession(&prepareResponseCaptureConn{}, getPu(""), "")
	require.NoError(t, err)
	proto := NewMysqlClientProtocol("", 42, ioSession, 1024, getPu("").SV)
	proto.SetSession(ses)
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
		{"update t set i=2", util.RunResult{AffectRows: 1, Update: &util.UpdateRows{Matched: 2, Changed: 1}}, 0, "Rows matched: 2  Changed: 1  Warnings: 0"},
		{"update t set i=i", util.RunResult{AffectRows: 2, Update: &util.UpdateRows{Matched: 2}}, 3, "Rows matched: 2  Changed: 0  Warnings: 3"},
		{"update t set i=0 where false", util.RunResult{}, 0, "Rows matched: 0  Changed: 0  Warnings: 0"},
		{"insert ignore into child values (10,1),(11,2)", util.RunResult{AffectRows: 1, Insert: &util.InsertRows{Records: 2, Duplicates: 1}}, 1, "Records: 2  Duplicates: 1  Warnings: 1"},
		{"insert ignore into child values (11,2)", util.RunResult{Insert: &util.InsertRows{Records: 1, Duplicates: 1}}, 1, ""},
		{"insert ignore into t select i from s", util.RunResult{AffectRows: 1, Insert: &util.InsertRows{Records: 2, Duplicates: 1}}, 1, "Records: 2  Duplicates: 1  Warnings: 1"},
		{"insert ignore into t values (-1),(2)", util.RunResult{AffectRows: 1, Insert: &util.InsertRows{Records: 1}}, 1, "Records: 1  Duplicates: 0  Warnings: 1"},
		{"insert ignore into t values (1,null),(2,99)", util.RunResult{AffectRows: 1, Insert: &util.InsertRows{Records: 2}}, 1, "Records: 2  Duplicates: 0  Warnings: 1"},
		{"insert ignore into t values (1,1),(2,-1)", util.RunResult{Insert: &util.InsertRows{Records: 1, Duplicates: 1}}, 2, "Records: 1  Duplicates: 1  Warnings: 2"},
		{"insert into t values (1),(2) on duplicate key update i=values(i)", util.RunResult{AffectRows: 2, Insert: &util.InsertRows{Records: 2, Duplicates: 1}}, 0, "Records: 2  Duplicates: 1  Warnings: 0"},
		{"insert into t select i from s on duplicate key update i=values(i)", util.RunResult{AffectRows: 3, Insert: &util.InsertRows{Records: 2, Duplicates: 2}}, 0, "Records: 2  Duplicates: 2  Warnings: 0"},
		{"replace into t values (1),(2)", util.RunResult{AffectRows: 3}, 0, "Records: 2  Duplicates: 1  Warnings: 0"},
		{"replace into t values (1,10),(1,20)", util.RunResult{AffectRows: 3, Insert: &util.InsertRows{Records: 2, Duplicates: 1}}, 0, "Records: 2  Duplicates: 1  Warnings: 0"},
		{"replace into t select * from s", util.RunResult{AffectRows: 4, Insert: &util.InsertRows{Records: 2, Duplicates: 2}}, 0, "Records: 2  Duplicates: 2  Warnings: 0"},
		{"replace into t values (1,10),(2,10),(2,20)", util.RunResult{AffectRows: 5, Insert: &util.InsertRows{Records: 3, Duplicates: 2}}, 0, "Records: 3  Duplicates: 2  Warnings: 0"},
		{"replace into t values (1)", util.RunResult{AffectRows: 2}, 0, ""},
		{"load data infile 'input.csv' into table t", util.RunResult{AffectRows: 2}, 1, "Records: 2  Deleted: 0  Skipped: 0  Warnings: 1"},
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
	defer ioSession.Close()
	proto := NewMysqlClientProtocol("", 42, ioSession, 1024, getPu("").SV)
	proto.SetSession(ses)
	proto.capability = CLIENT_PROTOCOL_41

	ctx := t.Context()
	stmt, err := mysql.ParseOne(ctx, "insert ignore into t select i from s", 1)
	require.NoError(t, err)
	defer stmt.Free()
	const warningTotal = 100000
	ses.errInfo.total = warningTotal
	execCtx := &ExecCtx{
		reqCtx:     ctx,
		stmt:       stmt,
		proc:       ses.GetProc(),
		runResult:  &util.RunResult{Insert: &util.InsertRows{Records: warningTotal, Duplicates: warningTotal}},
		isLastStmt: true,
	}
	require.NoError(t, NewMysqlResp(proto).respStatus(ses, execCtx))

	packets := splitProtocolPackets(t, wire.writes)
	require.Len(t, packets, 1)
	payload := packets[0]
	const info = "Records: 100000  Duplicates: 100000  Warnings: 100000"
	require.Len(t, payload, 8+len(info))
	require.EqualValues(t, math.MaxUint16, binary.LittleEndian.Uint16(payload[5:7]))
	require.EqualValues(t, len(info), payload[7])
	require.Equal(t, info, string(payload[8:]))
}
