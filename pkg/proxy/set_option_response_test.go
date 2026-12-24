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

package proxy

import (
	"context"
	"encoding/binary"
	"io"
	"net"
	"testing"
	"time"

	"github.com/matrixorigin/matrixone/pkg/common/runtime"
	"github.com/matrixorigin/matrixone/pkg/frontend"
	"github.com/stretchr/testify/require"
)

func normalOptionRequest() []byte {
	return []byte{3, 0, 0, 0, byte(frontend.COM_SET_OPTION), 0, 0}
}

func optionOKWithStatus(status uint16) []byte {
	packet := makeOKPacket(7)
	binary.LittleEndian.PutUint16(packet[7:9], status)
	return packet
}

func optionEOFOKWithStatus(status uint16) []byte {
	packet := optionOKWithStatus(status)
	packet[4] = 0xfe
	return packet
}

func TestSetOptionReplyTransactionState(t *testing.T) {
	const clean uint16 = frontend.SERVER_STATUS_AUTOCOMMIT
	const active uint16 = clean | frontend.SERVER_STATUS_IN_TRANS
	for _, test := range []struct {
		name          string
		deprecatesEOF bool
		initialTxn    bool
		wantTxn       bool
		reply         []byte
	}{
		{"statusless EOF during a transaction", false, true, true, []byte{1, 0, 0, 1, 0xfe}},
		{"statusless EOF outside a transaction", false, false, false, []byte{1, 0, 0, 1, 0xfe}},
		{"legacy EOF with active status", false, false, true, makeLegacyEOFPacket(active)},
		{"legacy EOF with clean status", false, true, false, makeLegacyEOFPacket(clean)},
		{"protocol OK with active status", true, false, true, optionOKWithStatus(active)},
		{"protocol OK with clean status", true, true, false, optionOKWithStatus(clean)},
		{"EOF-header OK with active status", true, false, true, optionEOFOKWithStatus(active)},
		{"EOF-header OK with clean status", true, true, false, optionEOFOKWithStatus(clean)},
	} {
		t.Run(test.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
			defer cancel()
			proxyBackend, backend := net.Pipe()
			defer proxyBackend.Close()
			defer backend.Close()
			proxyClient, client := net.Pipe()
			defer proxyClient.Close()
			defer client.Close()
			deadline, ok := ctx.Deadline()
			require.True(t, ok)
			require.NoError(t, backend.SetDeadline(deadline))
			require.NoError(t, client.SetDeadline(deadline))

			rt := runtime.DefaultRuntime()
			runtime.SetupServiceBasedRuntime("", rt)
			tunnel := newTunnel(ctx, rt.Logger(), newCounterSet())
			tunnel.clientDeprecatesEOF = test.deprecatesEOF
			backendConn := newMySQLConn(connServerName, proxyBackend, 0, nil, nil, false, 1)
			clientConn := newMySQLConn(connClientName, proxyClient, 0, nil, nil, false, 2)
			serverPipe := tunnel.newPipe(pipeServerToClient, backendConn, clientConn)
			serverPipe.mu.inTxn = test.initialTxn
			clientPipe := tunnel.newPipe(pipeClientToServer, clientConn, backendConn)
			tunnel.trackClientRequest(normalOptionRequest())

			pipeDone := make(chan error, 1)
			go func() { pipeDone <- serverPipe.kickoff(ctx, clientPipe) }()
			require.NoError(t, serverPipe.waitReady(ctx))
			writeDone := make(chan error, 1)
			go func() {
				_, err := backend.Write(test.reply)
				writeDone <- err
			}()
			forwarded := make([]byte, len(test.reply))
			_, err := io.ReadFull(client, forwarded)
			require.NoError(t, err)
			require.NoError(t, <-writeDone)
			require.Equal(t, test.reply, forwarded)
			require.Equal(t, !test.wantTxn, serverPipe.safeToTransfer())
			require.False(t, tunnel.hasInFlightClientRequest())
			tunnel.trackClientRequest([]byte{1, 0, 0, 0, byte(frontend.COM_PING)})
			require.True(t, tunnel.hasInFlightClientRequest())
			tunnel.trackServerResponse(optionOKWithStatus(clean))
			require.False(t, tunnel.hasInFlightClientRequest())

			require.NoError(t, backend.Close())
			select {
			case err := <-pipeDone:
				require.ErrorIs(t, err, io.EOF)
			case <-ctx.Done():
				t.Fatal("option response pipe did not stop")
			}
		})
	}
}
