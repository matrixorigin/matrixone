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

package proxy

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/gob"
	"fmt"
	"io"
	"net"
	"os"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/lni/goutils/leaktest"
	"github.com/matrixorigin/matrixone/pkg/clusterservice"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/morpc"
	"github.com/matrixorigin/matrixone/pkg/common/runtime"
	"github.com/matrixorigin/matrixone/pkg/defines"
	"github.com/matrixorigin/matrixone/pkg/frontend"
	"github.com/matrixorigin/matrixone/pkg/pb/metadata"
	pb "github.com/matrixorigin/matrixone/pkg/pb/query"
	"github.com/matrixorigin/matrixone/pkg/queryservice"
	qclient "github.com/matrixorigin/matrixone/pkg/queryservice/client"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func runTestWithQueryService(
	t *testing.T,
	cn metadata.CNService,
	fn func(cc *clientConn, addr string),
) {
	runTestWithQueryServiceHandler(t, cn, nil, fn)
}

func runTestWithQueryServiceHandler(
	t *testing.T,
	cn metadata.CNService,
	migrateConnToHandler func(context.Context, *pb.Request, *pb.Response, *morpc.Buffer) error,
	fn func(cc *clientConn, addr string),
) {
	sid := ""
	runtime.RunTest(
		sid,
		func(rt runtime.Runtime) {
			defer leaktest.AfterTest(t)()
			runtime.ServiceRuntime(sid).SetGlobalVariables(runtime.MOProtocolVersion, defines.MORPCLatestVersion)
			address := fmt.Sprintf("unix:///tmp/cn-%d-%s.sock",
				time.Now().Nanosecond(), cn.ServiceID)

			if err := os.RemoveAll(address[7:]); err != nil {
				panic(err)
			}
			cluster := clusterservice.NewMOCluster(
				sid,
				nil,
				0,
				clusterservice.WithDisableRefresh(),
				clusterservice.WithServices([]metadata.CNService{{
					ServiceID:    cn.ServiceID,
					SQLAddress:   cn.SQLAddress,
					QueryAddress: address,
				}}, nil))
			defer cluster.Close()
			runtime.ServiceRuntime(sid).SetGlobalVariables(runtime.ClusterService, cluster)
			runtime.SetupServiceBasedRuntime(cn.ServiceID, rt)

			qs, err := queryservice.NewQueryService(cn.ServiceID, address, morpc.Config{})
			assert.NoError(t, err)

			qt, err := qclient.NewQueryClient(cn.ServiceID, morpc.Config{})
			assert.NoError(t, err)

			qs.AddHandleFunc(pb.CmdMethod_MigrateConnFrom, func(ctx context.Context, req *pb.Request, resp *pb.Response, _ *morpc.Buffer) error {
				if req.MigrateConnFromRequest == nil {
					return moerr.NewInternalError(ctx, "bad request")
				}
				resp.MigrateConnFromResponse = &pb.MigrateConnFromResponse{
					DB:                            "d1",
					LastAffectedRows:              7,
					UserLevelLockReleaseSupported: true,
					RoleState:                     &pb.MigrateConnRoleState{PrimaryRoleID: 5},
				}
				// #34356 requires even an empty user-variable snapshot. Keep the
				// same mock usable with the 4.2 schema that predates this field.
				if field := reflect.ValueOf(resp.MigrateConnFromResponse).Elem().FieldByName("UserDefinedVars"); field.IsValid() {
					var snapshot bytes.Buffer
					if err := gob.NewEncoder(&snapshot).Encode(map[string]*frontend.UserDefinedVar{}); err != nil {
						return err
					}
					field.SetBytes(snapshot.Bytes())
				}
				return nil
			}, false)
			if migrateConnToHandler == nil {
				migrateConnToHandler = func(ctx context.Context, req *pb.Request, resp *pb.Response, _ *morpc.Buffer) error {
					if req.MigrateConnToRequest == nil {
						return moerr.NewInternalError(ctx, "bad request")
					}
					if req.MigrateConnToRequest.LastAffectedRows != 7 {
						return moerr.NewInternalErrorf(ctx, "unexpected last affected rows: %d",
							req.MigrateConnToRequest.LastAffectedRows)
					}
					resp.MigrateConnToResponse = &pb.MigrateConnToResponse{
						Success: true,
					}
					return nil
				}
			}
			qs.AddHandleFunc(pb.CmdMethod_MigrateConnTo, migrateConnToHandler, false)
			qs.AddHandleFunc(pb.CmdMethod_ResetSession, func(ctx context.Context, req *pb.Request, resp *pb.Response, _ *morpc.Buffer) error {
				if req.ResetSessionRequest == nil {
					return moerr.NewInternalError(ctx, "bad request")
				}
				resp.ResetSessionResponse = &pb.ResetSessionResponse{
					AuthString: nil,
					Success:    true,
				}
				return nil
			}, false)
			err = qs.Start()
			assert.NoError(t, err)

			cc, closeFn := createNewClientConn(t)
			defer closeFn()
			ccc := cc.(*clientConn)
			ccc.queryClient = qt
			ccc.moCluster = cluster
			fn(ccc, cn.SQLAddress)

			err = qs.Close()
			assert.NoError(t, err)
			err = qt.Close()
			assert.NoError(t, err)
		},
	)

}

func TestQueryServiceMigrateFrom(t *testing.T) {
	cn := metadata.CNService{ServiceID: "s1", SQLAddress: "127.0.0.1:9000"}
	runTestWithQueryService(t, cn, func(cc *clientConn, addr string) {
		resp, err := cc.migrateConnFrom(addr)
		assert.NoError(t, err)
		assert.NotNil(t, resp)
		assert.Equal(t, "d1", resp.DB)
		assert.Equal(t, int64(7), resp.LastAffectedRows)
	})
}

func TestQueryServiceMigrateTo(t *testing.T) {
	cn := metadata.CNService{ServiceID: "s1", SQLAddress: "pipe"}
	runTestWithQueryService(t, cn, func(cc *clientConn, addr string) {
		resp, err := cc.migrateConnFrom(addr)
		assert.NoError(t, err)
		assert.NotNil(t, resp)
		assert.Equal(t, "d1", resp.DB)

		c1, _ := net.Pipe()
		sc := newMockServerConn(c1)
		cc.migration.setVarStmts = append(cc.migration.setVarStmts, "set a=1")
		err = cc.migrateConnTo(sc, resp)
		assert.NoError(t, err)
	})
}

func TestQueryServiceMigrateToClearsReadDeadlineAfterControlReads(t *testing.T) {
	cn := metadata.CNService{ServiceID: "s1", SQLAddress: "pipe"}
	handler := func(_ context.Context, req *pb.Request, resp *pb.Response, _ *morpc.Buffer) error {
		assert.Equal(t, []string{"set @mode = 'PIPES_AS_CONCAT'"}, req.MigrateConnToRequest.SetVarStmts)
		resp.MigrateConnToResponse = &pb.MigrateConnToResponse{Success: true}
		return nil
	}
	runTestWithQueryServiceHandler(t, cn, handler, func(cc *clientConn, _ string) {
		local, remote := net.Pipe()
		defer remote.Close()
		raw := &phaseDeadlineConn{Conn: local}
		statements := make([]string, 0, 1)
		sc := &deadlineRearmingServerConn{
			ServerConn: newMockServerConn(raw),
			raw:        raw,
			statements: &statements,
		}
		defer sc.Close()

		cc.migration.setVarStmts = []string{"set @mode = 'PIPES_AS_CONCAT'"}
		require.NoError(t, cc.migrateConnTo(sc, &pb.MigrateConnFromResponse{LastAffectedRows: 7}))
		assert.Equal(t, []string{
			"/* cloud_nonuser */ set transferred=1;",
		}, statements)
		assert.True(t, raw.readDeadline().IsZero(),
			"migration must clear the deadline armed by its final control read")
	})
}

func TestQueryServiceMigrateToRejectsReadDeadlineClearFailure(t *testing.T) {
	cn := metadata.CNService{ServiceID: "s1", SQLAddress: "pipe"}
	runTestWithQueryService(t, cn, func(cc *clientConn, _ string) {
		local, remote := net.Pipe()
		defer remote.Close()
		raw := &phaseDeadlineConn{Conn: local, failClear: true}
		sc := &deadlineRearmingServerConn{
			ServerConn: newMockServerConn(raw),
			raw:        raw,
		}
		defer sc.Close()

		err := cc.migrateConnTo(sc, &pb.MigrateConnFromResponse{})
		assert.ErrorContains(t, err, "read deadline clear failed")
		assert.False(t, raw.readDeadline().IsZero(),
			"a failed clear must not make the backend eligible for handoff")
	})
}

func TestMigrateConnToUsesTransferDeadline(t *testing.T) {
	cn := metadata.CNService{ServiceID: "s1", SQLAddress: "pipe"}
	transferDeadline := make(chan time.Time, 1)
	handler := func(ctx context.Context, req *pb.Request, resp *pb.Response, _ *morpc.Buffer) error {
		if req.MigrateConnToRequest == nil {
			return moerr.NewInternalError(ctx, "bad request")
		}
		expectedDeadline := <-transferDeadline
		actualDeadline, ok := ctx.Deadline()
		if !ok {
			return moerr.NewInternalError(ctx, "missing migration deadline")
		}
		if actualDeadline.Before(expectedDeadline.Add(-time.Millisecond)) {
			return moerr.NewInternalErrorf(ctx,
				"migration deadline %s is earlier than transfer deadline %s",
				actualDeadline, expectedDeadline)
		}
		resp.MigrateConnToResponse = &pb.MigrateConnToResponse{Success: true}
		return nil
	}
	runTestWithQueryServiceHandler(t, cn, handler, func(cc *clientConn, _ string) {
		local, remote := net.Pipe()
		defer remote.Close()
		sc := newMockServerConn(local)
		defer sc.Close()

		ctx, cancel := context.WithTimeout(context.Background(), defaultTransferTimeout)
		defer cancel()
		deadline, ok := ctx.Deadline()
		assert.True(t, ok)
		transferDeadline <- deadline
		err := cc.migrateConnToContext(ctx, sc, &pb.MigrateConnFromResponse{})
		assert.NoError(t, err)
	})
}

func TestMigrateConnToPropagatesCancellation(t *testing.T) {
	cn := metadata.CNService{ServiceID: "s1", SQLAddress: "pipe"}
	handlerEntered := make(chan struct{})
	handlerRelease := make(chan struct{})
	handlerDone := make(chan struct{})
	handler := func(ctx context.Context, req *pb.Request, resp *pb.Response, _ *morpc.Buffer) error {
		defer close(handlerDone)
		if req.MigrateConnToRequest == nil {
			return moerr.NewInternalError(ctx, "bad request")
		}
		close(handlerEntered)
		<-handlerRelease
		resp.MigrateConnToResponse = &pb.MigrateConnToResponse{Success: true}
		return nil
	}
	runTestWithQueryServiceHandler(t, cn, handler, func(cc *clientConn, _ string) {
		local, remote := net.Pipe()
		defer remote.Close()
		sc := newMockServerConn(local)
		defer sc.Close()

		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		result := make(chan error, 1)
		go func() {
			result <- cc.migrateConnToContext(ctx, sc, &pb.MigrateConnFromResponse{})
		}()

		handlerReleased := false
		defer func() {
			if !handlerReleased {
				close(handlerRelease)
			}
		}()
		select {
		case <-handlerEntered:
		case <-time.After(time.Second):
			t.Fatal("MigrateConnTo handler was not called")
		}

		cancel()
		select {
		case err := <-result:
			assert.ErrorIs(t, err, context.Canceled)
		case <-time.After(time.Second):
			t.Fatal("MigrateConnTo ignored transfer cancellation")
		}

		close(handlerRelease)
		handlerReleased = true
		select {
		case <-handlerDone:
		case <-time.After(time.Second):
			t.Fatal("MigrateConnTo handler did not finish")
		}
	})
}

func TestMigrateConnToContextCancelsReplay(t *testing.T) {
	local, remote := net.Pipe()
	defer remote.Close()
	blocked := newBlockingContextServerConn(local)
	defer blocked.Close()
	cc := &clientConn{}
	ctx, cancel := context.WithCancel(context.Background())
	result := make(chan error, 1)
	go func() {
		result <- cc.migrateConnToContext(ctx, blocked, &pb.MigrateConnFromResponse{})
	}()

	select {
	case <-blocked.entered:
	case <-time.After(time.Second):
		t.Fatal("migration replay did not enter backend ExecStmt")
	}
	cancel()
	select {
	case err := <-result:
		assert.ErrorIs(t, err, context.Canceled)
	case <-time.After(time.Second):
		t.Fatal("migration replay ignored transfer cancellation")
	}
}

type migrationUserLockQueryClient struct {
	sourceError                   error
	sourceCalls                   int
	userLevelLocks                []*pb.UserLevelLock
	userLevelLockReleaseSupported bool
}

func (c *migrationUserLockQueryClient) ServiceID() string {
	return "s1"
}

func (c *migrationUserLockQueryClient) SendMessage(ctx context.Context, address string, req *pb.Request) (*pb.Response, error) {
	switch req.CmdMethod {
	case pb.CmdMethod_MigrateConnFrom:
		c.sourceCalls++
		if c.sourceError != nil {
			return nil, c.sourceError
		}
		return &pb.Response{MigrateConnFromResponse: &pb.MigrateConnFromResponse{
			DB:                            "d1",
			UserLevelLocks:                c.userLevelLocks,
			UserLevelLockReleaseSupported: c.userLevelLockReleaseSupported,
			RoleState:                     &pb.MigrateConnRoleState{},
		}}, nil
	default:
		return nil, moerr.NewInternalError(ctx, "unexpected request")
	}
}

func (c *migrationUserLockQueryClient) NewRequest(method pb.CmdMethod) *pb.Request {
	return &pb.Request{CmdMethod: method}
}

func (c *migrationUserLockQueryClient) Release(response *pb.Response) {}

func (c *migrationUserLockQueryClient) Close() error {
	return nil
}

func TestMigrateConnContextRejectsUserLevelLocks(t *testing.T) {
	cn := metadata.CNService{ServiceID: "s1", SQLAddress: "pipe", QueryAddress: "query"}
	cluster := clusterservice.NewMOCluster(
		"",
		nil,
		0,
		clusterservice.WithDisableRefresh(),
		clusterservice.WithServices([]metadata.CNService{cn}, nil))
	defer cluster.Close()

	cc, closeFn := createNewClientConn(t)
	defer closeFn()
	ccc := cc.(*clientConn)
	ccc.queryClient = &migrationUserLockQueryClient{
		userLevelLocks:                []*pb.UserLevelLock{{Name: "migration_lock", Count: 1}},
		userLevelLockReleaseSupported: true,
	}
	ccc.moCluster = cluster

	_, err := ccc.migrationSourceContext(context.Background(), "pipe")
	assert.ErrorContains(t, err, "cannot migrate connection while user-level locks are held")
}

func TestMigrateConnContextRejectsOldUserLevelLockProtocol(t *testing.T) {
	cn := metadata.CNService{ServiceID: "s1", SQLAddress: "pipe", QueryAddress: "query"}
	cluster := clusterservice.NewMOCluster(
		"",
		nil,
		0,
		clusterservice.WithDisableRefresh(),
		clusterservice.WithServices([]metadata.CNService{cn}, nil))
	defer cluster.Close()

	cc, closeFn := createNewClientConn(t)
	defer closeFn()
	ccc := cc.(*clientConn)
	ccc.queryClient = &migrationUserLockQueryClient{}
	ccc.moCluster = cluster

	_, err := ccc.migrationSourceContext(context.Background(), "pipe")
	assert.ErrorContains(t, err, "cannot migrate connection from CN without user-level lock release support")
}

func TestMigrateConnSourceRefusalStopsBeforeRouting(t *testing.T) {
	cn := metadata.CNService{ServiceID: "s1", SQLAddress: "pipe", QueryAddress: "query"}
	cluster := clusterservice.NewMOCluster("", nil, 0, clusterservice.WithDisableRefresh(),
		clusterservice.WithServices([]metadata.CNService{cn}, nil))
	t.Cleanup(cluster.Close)

	raw, closeFn := createNewClientConn(t)
	t.Cleanup(closeFn)
	cc := raw.(*clientConn)
	source := &migrationUserLockQueryClient{sourceError: moerr.GetOkExpectedNotSafeToStartTransfer()}
	router := &testRouter{mod: 1}
	cc.queryClient, cc.moCluster, cc.router = source, cluster, router
	conn, err := cc.connectToBackendContext(t.Context(), "pipe")
	require.ErrorIs(t, err, moerr.GetOkExpectedNotSafeToStartTransfer())
	require.Nil(t, conn)
	require.Equal(t, 1, source.sourceCalls)
	require.Zero(t, router.cnt)
}

func stageSetPacket(t *testing.T, cc *clientConn, sql string) {
	t.Helper()
	packet := makeSimplePacket(sql)
	cc.tun.trackClientRequest(packet)
	event, consumed := makeEvent(packet, nil)
	require.False(t, consumed)
	require.IsType(t, &setVarEvent{}, event)
	set := event.(*setVarEvent)
	set.waitC = make(chan struct{}, 1)
	require.NoError(t, cc.HandleEvent(t.Context(), set, nil))
	require.Len(t, set.waitC, 1)
}

func moreResultsOK() []byte {
	packet := makeOKPacket(7)
	binary.LittleEndian.PutUint16(packet[7:9], frontend.SERVER_MORE_RESULTS_EXISTS)
	return packet
}

func TestReviewReadOnlyMigration(t *testing.T) {
	for sql, want := range map[string]string{
		"SET SESSION transaction_read_only=1; SELECT 1":                            "1",
		"SELECT ';'; SET SESSION TRANSACTION READ ONLY":                            "1",
		"SET SESSION transaction_read_only=1; SET SESSION transaction_read_only=0": "0",
		"SET SESSION TRANSACTION READ WRITE":                                       "0",
		"SET TRANSACTION READ ONLY; SELECT 1":                                      "",
		"SET @transaction_read_only=1; SELECT 1":                                   "",
		"SET GLOBAL transaction_read_only=1; SELECT 1":                             "",
	} {
		event, consumed := makeEvent(makeSimplePacket(sql), nil)
		require.False(t, consumed)
		if want != "" {
			want = "set session transaction_read_only=" + want
		}
		require.IsType(t, &setVarEvent{}, event, sql)
		require.Equal(t, want, event.(*setVarEvent).stmt, sql)
	}
	handler := func(_ context.Context, req *pb.Request, resp *pb.Response, _ *morpc.Buffer) error {
		assert.Equal(t, []string{"set session transaction_read_only=1"}, req.MigrateConnToRequest.SetVarStmts)
		resp.MigrateConnToResponse = &pb.MigrateConnToResponse{Success: true}
		return nil
	}
	runTestWithQueryServiceHandler(t, metadata.CNService{ServiceID: "s1", SQLAddress: "pipe"}, handler, func(cc *clientConn, addr string) {
		cc.tun = &tunnel{}
		stageSetPacket(t, cc, "SET SESSION transaction_read_only=1; SELECT 1")
		require.Empty(t, cc.migration.setVarStmts)
		cc.tun.trackServerResponse(moreResultsOK())
		cc.tun.trackServerResponse([]byte{1, 0, 0, 2, 1}) // column count
		cc.tun.trackServerResponse(makeLegacyEOFPacket(0))
		cc.tun.trackServerResponse([]byte{2, 0, 0, 5, 1, '1'})
		require.Empty(t, cc.migration.setVarStmts)
		_, err := cc.migrationSourceContext(t.Context(), addr)
		require.ErrorIs(t, err, moerr.GetOkExpectedNotSafeToStartTransfer())
		cc.tun.trackServerResponse(makeLegacyEOFPacket(0))
		source, err := cc.migrationSourceContext(t.Context(), addr)
		require.NoError(t, err)
		local, remote := net.Pipe()
		defer local.Close()
		defer remote.Close()
		sc := newMockServerConn(local)
		require.NoError(t, cc.migrateConnTo(sc, source))

		stageSetPacket(t, cc, "INSERT INTO p VALUES(7); SET SESSION transaction_read_only=0")
		denied := makeErrPacket(9)
		binary.LittleEndian.PutUint16(denied[5:7], 1792)
		copy(denied[7:], "#25006")
		cc.tun.trackServerResponse(denied)
		require.False(t, cc.tun.hasInFlightClientRequest())
		require.Equal(t, []string{"set session transaction_read_only=1"}, cc.migration.setVarStmts)
		_, err = cc.migrationSourceContext(t.Context(), addr)
		require.ErrorIs(t, err, moerr.GetOkExpectedNotSafeToStartTransfer())
		require.ErrorIs(t, cc.migrateConnTo(sc, source), moerr.GetOkExpectedNotSafeToStartTransfer())
	})
}

func TestUnconfirmedSetRefusesMigration(t *testing.T) {
	for _, tt := range []struct {
		name, sql string
		responses [][]byte
	}{
		{"failed single", "SET SESSION transaction_read_only=0", [][]byte{makeErrPacket(9)}},
		{"partial success", "SET SESSION transaction_read_only=1; SELECT missing", [][]byte{moreResultsOK(), makeErrPacket(9)}},
		{"partial failure", "SET SESSION transaction_read_only=1; SELECT missing; SET SESSION transaction_read_only=0", [][]byte{moreResultsOK(), makeErrPacket(9)}},
		{"early terminal", "SELECT 1; SET SESSION transaction_read_only=0", [][]byte{makeOKPacket(7)}},
		{"unsupported assignment", "SET SESSION transaction_read_only=ON; SELECT 1", [][]byte{moreResultsOK(), makeOKPacket(7)}},
		{"unparsed", "SET SESSION transaction_read_only=1; SELECT '", [][]byte{makeErrPacket(9)}},
		{"pipelined", "SET SESSION transaction_read_only=0", nil},
	} {
		t.Run(tt.name, func(t *testing.T) {
			cc := &clientConn{tun: &tunnel{}}
			cc.migration.setVarStmtMap = make(map[string]struct{})
			stageSetPacket(t, cc, tt.sql)
			for _, response := range tt.responses {
				cc.tun.trackServerResponse(response)
			}
			// A later successful command cannot confirm an earlier SET.
			cc.tun.trackClientRequest(makeSimplePacket("do 1"))
			cc.tun.trackServerResponse(makeOKPacket(7))
			require.Empty(t, cc.migration.setVarStmts)
			_, err := cc.migrationSourceContext(t.Context(), "pipe")
			require.ErrorIs(t, err, moerr.GetOkExpectedNotSafeToStartTransfer())
		})
	}
}

type migrationPacketSink struct {
	net.Conn
	data bytes.Buffer
}

func (s *migrationPacketSink) Write(p []byte) (int, error) { return s.data.Write(p) }

func TestStreamedQueryRefusesSetReplay(t *testing.T) {
	tun := newTunnel(t.Context(), runtime.DefaultRuntime().Logger(), newCounterSet())
	defer tun.ctxCancel()
	packet := makeSimplePacket("SET SESSION transaction_read_only=1;" + strings.Repeat(" ", defaultBufLen+defaultExtraBufLen) + "SELECT missing")
	src := newMySQLConn(connClientName, nil, 0, nil, nil, false, 1)
	src.src = bytes.NewReader(packet)
	sink := &migrationPacketSink{}
	dst := newMySQLConn(connServerName, sink, 0, nil, nil, false, 2)
	csp := tun.newPipe(pipeClientToServer, src, dst)
	require.ErrorIs(t, csp.kickoff(t.Context(), nil), io.EOF)
	require.Equal(t, packet, sink.data.Bytes())
	tun.trackServerResponse(moreResultsOK())
	tun.trackServerResponse(makeErrPacket(9))
	require.False(t, tun.hasInFlightClientRequest())
	cc := &clientConn{tun: tun}
	_, err := cc.migrationSourceContext(t.Context(), "pipe")
	require.ErrorIs(t, err, moerr.GetOkExpectedNotSafeToStartTransfer())
}

func TestSilentCommandErrorCannotConfirmSet(t *testing.T) {
	tun := newTunnel(t.Context(), runtime.DefaultRuntime().Logger(), newCounterSet())
	defer tun.ctxCancel()
	cc := &clientConn{tun: tun}
	cc.migration.setVarStmtMap = make(map[string]struct{})
	stageSetPacket(t, cc, "SET SESSION transaction_read_only=1")
	tun.trackServerResponse(makeOKPacket(7))

	// CLOSE normally has no response. Its unknown-statement error arrives
	// after the proxy has already forwarded the next COM_QUERY.
	closeStmt := []byte{5, 0, 0, 0, byte(frontend.COM_STMT_CLOSE), 99, 0, 0, 0}
	packets := append(closeStmt, makeSimplePacket("SELECT 1; SELECT 2")...)
	src := newMySQLConn(connClientName, nil, 0, nil, nil, false, 1)
	src.src = bytes.NewReader(packets)
	sink := &migrationPacketSink{}
	dst := newMySQLConn(connServerName, sink, 0, nil, nil, false, 2)
	require.ErrorIs(t, tun.newPipe(pipeClientToServer, src, dst).kickoff(t.Context(), nil), io.EOF)
	require.Equal(t, packets, sink.data.Bytes())
	require.True(t, tun.hasInFlightClientRequest())
	unknown := makeErrPacket(9)
	binary.LittleEndian.PutUint16(unknown[5:7], 1243)
	tun.trackServerResponse(unknown)
	stageSetPacket(t, cc, "INSERT INTO p VALUES(7); SET SESSION transaction_read_only=0")
	for _, status := range []uint16{frontend.SERVER_MORE_RESULTS_EXISTS, 0} {
		tun.trackServerResponse([]byte{1, 0, 0, 1, 1})
		tun.trackServerResponse(makeLegacyEOFPacket(0))
		tun.trackServerResponse([]byte{2, 0, 0, 4, 1, '1'})
		tun.trackServerResponse(makeLegacyEOFPacket(status))
	}
	want := []string{"set session transaction_read_only=1"}
	require.Equal(t, want, cc.migration.setVarStmts)
	_, err := cc.migrationReplay()
	require.ErrorIs(t, err, moerr.GetOkExpectedNotSafeToStartTransfer())
	denied := makeErrPacket(9)
	binary.LittleEndian.PutUint16(denied[5:7], 1792)
	tun.trackServerResponse(denied)
	require.Equal(t, want, cc.migration.setVarStmts)
	_, err = cc.migrationSourceContext(t.Context(), "pipe")
	require.ErrorIs(t, err, moerr.GetOkExpectedNotSafeToStartTransfer())
}

func TestSilentCommandOrdering(t *testing.T) {
	for _, cmd := range []frontend.CommandType{frontend.COM_STMT_CLOSE, frontend.COM_STMT_SEND_LONG_DATA} {
		cc := &clientConn{tun: &tunnel{}}
		cc.migration.setVarStmtMap = make(map[string]struct{})
		silent := []byte{7, 0, 0, 0, byte(cmd), 1, 0, 0, 0, 0, 0}
		cc.tun.trackClientRequest(silent)
		stageSetPacket(t, cc, "SET SESSION transaction_read_only=1")
		cc.tun.trackServerResponse(makeOKPacket(7))
		replay, err := cc.migrationReplay()
		require.NoError(t, err)
		require.Equal(t, []string{"set session transaction_read_only=1"}, replay)

		// A silent command pipelined behind a SET invalidates the pending entry.
		stageSetPacket(t, cc, "SET SESSION transaction_read_only=0")
		cc.tun.trackClientRequest(silent)
		cc.tun.trackServerResponse(makeOKPacket(7))
		require.Equal(t, replay, cc.migration.setVarStmts)
		_, err = cc.migrationReplay()
		require.ErrorIs(t, err, moerr.GetOkExpectedNotSafeToStartTransfer())
	}
}

func TestIndirectSetPinsMigration(t *testing.T) {
	for _, sql := range []string{
		"SET SESSION transaction_read_only=0; EXECUTE s; DEALLOCATE PREPARE s",
		"EXECUTE s", "SELECT 1; EXECUTE s", "CALL p()", "SELECT 1; CALL p()",
	} {
		t.Run(sql, func(t *testing.T) {
			cc := &clientConn{tun: &tunnel{}}
			cc.migration.setVarStmtMap = make(map[string]struct{})
			cc.tun.trackClientRequest(makeSimplePacket("PREPARE s FROM 'SET SESSION transaction_read_only=1'"))
			cc.tun.trackServerResponse(makeOKPacket(7))
			stageSetPacket(t, cc, sql)
			for i := 0; i < strings.Count(sql, ";"); i++ {
				cc.tun.trackServerResponse(moreResultsOK())
			}
			cc.tun.trackServerResponse(makeOKPacket(7))
			require.False(t, cc.tun.hasInFlightClientRequest())
			require.Empty(t, cc.migration.setVarStmts)
			_, err := cc.migrationReplay()
			require.ErrorIs(t, err, moerr.GetOkExpectedNotSafeToStartTransfer())
		})
	}
	t.Run("binary execute", func(t *testing.T) {
		cc := &clientConn{tun: &tunnel{}}
		cc.tun.trackClientRequest([]byte{10, 0, 0, 0, byte(frontend.COM_STMT_EXECUTE), 1, 0, 0, 0, 0, 1, 0, 0, 0})
		cc.tun.trackServerResponse(makeOKPacket(7))
		require.False(t, cc.tun.hasInFlightClientRequest())
		_, err := cc.migrationReplay()
		require.ErrorIs(t, err, moerr.GetOkExpectedNotSafeToStartTransfer())
	})
}
