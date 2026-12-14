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
	"testing"
	"time"

	"github.com/golang/mock/gomock"
	"github.com/stretchr/testify/require"
)

func TestStatisticsText(t *testing.T) {
	startedAt := time.Unix(100, 0)
	rm := &RoutineManager{
		startedAt: startedAt,
		clients:   map[*Conn]*Routine{new(Conn): new(Routine)},
	}
	rm.questions.Store(13)
	require.Equal(t, "Uptime: 4  Threads: 1  Questions: 13  Slow queries: 0  Opens: 0  Flush tables: 0  Open tables: 0  Queries per second avg: 3.250",
		rm.statisticsText(startedAt.Add(4*time.Second)))
	require.Contains(t, rm.statisticsText(startedAt.Add(time.Millisecond)), "Queries per second avg: 0.000")
	require.Contains(t, (*RoutineManager)(nil).statisticsText(startedAt), "Uptime: 0  Threads: 0  Questions: 0")
}

func TestComStatisticsPacketAndPing(t *testing.T) {
	ctx := context.Background()
	ctrl := gomock.NewController(t)
	ses := newTestSession(t, ctrl)
	ses.txnHandler = &TxnHandler{}
	ses.setRoutineManager(&RoutineManager{clients: map[*Conn]*Routine{new(Conn): new(Routine)}})
	ec := newTestExecCtx(ctx, ctrl)
	raw, conn := newTestConn(t, NewLeakCheckAllocator())
	t.Cleanup(func() { require.NoError(t, conn.Close()) })
	proto := &MysqlProtocolImpl{tcpConn: conn, io: gIO, capability: CLIENT_PROTOCOL_41 | CLIENT_SESSION_TRACK}
	proto.SetSession(ses)

	setRowCount(ses, ses.GetProc(), 7)
	stats, err := ExecRequest(ses, ec, &Request{cmd: COM_STATISTICS})
	require.NoError(t, err)
	require.Equal(t, StatisticsResponse, stats.category)
	require.Equal(t, int64(7), ses.GetLastAffectedRows())
	proto.SetSequenceID(1)
	require.NoError(t, proto.WriteResponse(ctx, stats))
	require.Equal(t, makePacket([]byte(stats.data.(string)), 1), raw.data)

	raw.data = nil
	ping, err := ExecRequest(ses, ec, &Request{cmd: COM_PING})
	require.NoError(t, err)
	proto.SetSequenceID(1)
	require.NoError(t, proto.WriteResponse(ctx, ping))
	require.Equal(t, []byte{7, 0, 0, 1, 0, 0, 0, 0x10, 0x08, 0, 0}, raw.data)
}
