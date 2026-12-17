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
	"fmt"
	"io"
	"net"
	"os"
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
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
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
	runTestWithQueryServiceHandlers(t, cn, migrateConnToHandler, nil, fn)
}

func runTestWithQueryServiceResetHandler(
	t *testing.T,
	cn metadata.CNService,
	resetSessionHandler func(context.Context, *pb.Request, *pb.Response, *morpc.Buffer) error,
	fn func(cc *clientConn, addr string),
) {
	runTestWithQueryServiceHandlers(t, cn, nil, resetSessionHandler, fn)
}

func runTestWithQueryServiceHandlers(
	t *testing.T,
	cn metadata.CNService,
	migrateConnToHandler func(context.Context, *pb.Request, *pb.Response, *morpc.Buffer) error,
	resetSessionHandler func(context.Context, *pb.Request, *pb.Response, *morpc.Buffer) error,
	fn func(cc *clientConn, addr string),
) {
	runTestWithQueryServiceHandlersAndRefresh(
		t, cn, migrateConnToHandler, resetSessionHandler, nil, fn)
}

func runTestWithQueryServiceHandlersAndRefresh(
	t *testing.T,
	cn metadata.CNService,
	migrateConnToHandler func(context.Context, *pb.Request, *pb.Response, *morpc.Buffer) error,
	resetSessionHandler func(context.Context, *pb.Request, *pb.Response, *morpc.Buffer) error,
	refreshSessionAuthHandler func(context.Context, *pb.Request, *pb.Response, *morpc.Buffer) error,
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
				if !req.MigrateConnFromRequest.TempTableMigrationSupported {
					return moerr.NewInternalError(ctx, "missing temporary-table migration capability")
				}
				if !req.MigrateConnFromRequest.LastInsertIDMigrationSupported {
					return moerr.NewInternalError(ctx, "missing LAST_INSERT_ID migration capability")
				}
				resp.MigrateConnFromResponse = &pb.MigrateConnFromResponse{
					Principal:                     &pb.MigrateSessionPrincipal{},
					UserDefinedVarsReplayable:     true,
					SystemVariablesReplayable:     true,
					DB:                            "d1",
					LastAffectedRows:              7,
					LastInsertID:                  13,
					LastInsertIDExported:          true,
					FoundRows:                     11,
					UserLevelLockReleaseSupported: true,
					TempTableStateExported:        true,
					PreparedStmtCursorsChecked:    true,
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
					resp.MigrateConnToResponse = &pb.MigrateConnToResponse{PrincipalVerified: true,
						Success: true,
					}
					return nil
				}
			}
			// Existing state-replay oracles apply to final import. A state-free
			// principal preflight precedes it and must not enter those handlers.
			importHandler := migrateConnToHandler
			qs.AddHandleFunc(pb.CmdMethod_MigrateConnTo, func(ctx context.Context, req *pb.Request, resp *pb.Response, buf *morpc.Buffer) error {
				if req.MigrateConnToRequest != nil && req.MigrateConnToRequest.VerifyPrincipalOnly {
					require.Equal(t, &pb.MigrateSessionPrincipal{}, req.MigrateConnToRequest.Principal)
					require.False(t, req.MigrateConnToRequest.LastInsertIDExported)
					resp.MigrateConnToResponse = &pb.MigrateConnToResponse{Success: true, PrincipalVerified: true}
					return nil
				}
				return importHandler(ctx, req, resp, buf)
			}, false)
			qs.AddHandleFunc(pb.CmdMethod_ResetSession, func(ctx context.Context, req *pb.Request, resp *pb.Response, buf *morpc.Buffer) error {
				if resetSessionHandler != nil {
					return resetSessionHandler(ctx, req, resp, buf)
				}
				if req.ResetSessionRequest == nil {
					return moerr.NewInternalError(ctx, "bad request")
				}
				resp.ResetSessionResponse = &pb.ResetSessionResponse{
					AuthString: nil,
					Success:    true,
				}
				return nil
			}, false)
			if refreshSessionAuthHandler == nil {
				refreshSessionAuthHandler = func(ctx context.Context, req *pb.Request, resp *pb.Response, _ *morpc.Buffer) error {
					if req.RefreshSessionAuthRequest == nil {
						return moerr.NewInternalError(ctx, "bad request")
					}
					resp.RefreshSessionAuthResponse = &pb.RefreshSessionAuthResponse{
						AuthString: []byte("auth"),
						Success:    true,
					}
					return nil
				}
			}
			qs.AddHandleFunc(pb.CmdMethod_RefreshSessionAuth, refreshSessionAuthHandler, false)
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
		assert.Equal(t, uint64(13), resp.LastInsertID)
		assert.Equal(t, uint64(11), resp.FoundRows)
	})
}

func TestMigrateConnFromRejectsCNWithoutTempTableSnapshotSupport(t *testing.T) {
	cn := metadata.CNService{ServiceID: "s1", SQLAddress: "pipe", QueryAddress: "query"}
	cluster := clusterservice.NewMOCluster(
		"", nil, 0,
		clusterservice.WithDisableRefresh(),
		clusterservice.WithServices([]metadata.CNService{cn}, nil),
	)
	defer cluster.Close()

	cc, closeFn := createNewClientConn(t)
	defer closeFn()
	ccc := cc.(*clientConn)
	queryClient := &migrationUserLockQueryClient{omitTempTableState: true}
	ccc.queryClient = queryClient
	ccc.moCluster = cluster

	_, err := ccc.migrateConnFromContext(context.Background(), "pipe")
	require.Error(t, err)
	require.True(t, moerr.IsMoErrCode(err, moerr.OkExpectedNotSafeToStartTransfer))
	require.Equal(t, 1, queryClient.releaseCount)
}

func TestQueryServiceMigrateTo(t *testing.T) {
	cn := metadata.CNService{ServiceID: "s1", SQLAddress: "pipe"}
	handler := func(ctx context.Context, req *pb.Request, resp *pb.Response, _ *morpc.Buffer) error {
		if req.MigrateConnToRequest == nil {
			return moerr.NewInternalError(ctx, "bad request")
		}
		if req.MigrateConnToRequest.LastAffectedRows != 7 {
			return moerr.NewInternalErrorf(ctx, "unexpected last affected rows: %d",
				req.MigrateConnToRequest.LastAffectedRows)
		}
		if req.MigrateConnToRequest.FoundRows != 11 {
			return moerr.NewInternalErrorf(ctx, "unexpected found rows: %d",
				req.MigrateConnToRequest.FoundRows)
		}
		if req.MigrateConnToRequest.LastInsertID != 13 {
			return moerr.NewInternalErrorf(ctx, "unexpected last insert id: %d",
				req.MigrateConnToRequest.LastInsertID)
		}
		if !req.MigrateConnToRequest.LastInsertIDExported {
			return moerr.NewInternalError(ctx, "missing exported LAST_INSERT_ID state")
		}
		resp.MigrateConnToResponse = &pb.MigrateConnToResponse{PrincipalVerified: true, Success: true}
		return nil
	}
	runTestWithQueryServiceHandler(t, cn, handler, func(cc *clientConn, addr string) {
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
	runTestWithQueryService(t, cn, func(cc *clientConn, _ string) {
		local, remote := net.Pipe()
		defer remote.Close()
		raw := &phaseDeadlineConn{Conn: local}
		statements := make([]string, 0, 2)
		sc := &deadlineRearmingServerConn{
			ServerConn: newMockServerConn(raw),
			raw:        raw,
			statements: &statements,
		}
		defer sc.Close()

		cc.migration.setVarStmts = []string{"set @mode = 'PIPES_AS_CONCAT'"}
		require.NoError(t, cc.migrateConnTo(sc, &pb.MigrateConnFromResponse{
			Principal:                 &pb.MigrateSessionPrincipal{},
			UserDefinedVarsReplayable: true,
			SystemVariablesReplayable: true,
			LastAffectedRows:          7,
			LastInsertIDExported:      true,
		}))
		assert.Equal(t, []string{
			"/* cloud_nonuser */ set transferred=1;",
			"set @mode = 'PIPES_AS_CONCAT'",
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

		err := cc.migrateConnTo(sc, &pb.MigrateConnFromResponse{Principal: &pb.MigrateSessionPrincipal{}, UserDefinedVarsReplayable: true, SystemVariablesReplayable: true, LastInsertIDExported: true})
		assert.ErrorContains(t, err, "read deadline clear failed")
		assert.False(t, raw.readDeadline().IsZero(),
			"a failed clear must not make the backend eligible for handoff")
	})
}

func TestQueryServiceMigrateToRejectsDependentPreparedOnOldTarget(t *testing.T) {
	cn := metadata.CNService{ServiceID: "s1", SQLAddress: "pipe"}
	runTestWithQueryService(t, cn, func(cc *clientConn, _ string) {
		targetRuntime := runtime.ServiceRuntime(cn.ServiceID)
		previous, _ := targetRuntime.GetGlobalVariables(runtime.MOProtocolVersion)
		defer targetRuntime.SetGlobalVariables(runtime.MOProtocolVersion, previous)
		targetRuntime.SetGlobalVariables(runtime.MOProtocolVersion, defines.MORPCVersion111)
		local, remote := net.Pipe()
		defer remote.Close()
		sc := &recordingMigrationServerConn{mockServerConn: newMockServerConn(local)}
		defer sc.Close()
		err := cc.migrateConnTo(sc, &pb.MigrateConnFromResponse{Principal: &pb.MigrateSessionPrincipal{},
			LastInsertIDExported: true,
			PrepareStmts:         []*pb.PrepareStmt{{Name: "p", SQL: "select 1", RequiredProtocolVersion: defines.MORPCVersion112}},
		})
		assert.ErrorContains(t, err, "requires protocol version 112")
		for _, version := range []int64{defines.MORPCVersion20, defines.MORPCVersion21} {
			targetRuntime.SetGlobalVariables(runtime.MOProtocolVersion, version)
			err = cc.migrateConnTo(sc, &pb.MigrateConnFromResponse{Principal: &pb.MigrateSessionPrincipal{},
				LastInsertIDExported: true, SystemVariablesExported: true, SystemVariablesReplayable: true,
				PrepareStmts: []*pb.PrepareStmt{{SQL: "do @x:=1", RequiredProtocolVersion: defines.MORPCVersion22}},
			})
			require.ErrorContains(t, err, "requires protocol version 22")
		}
		assert.Empty(t, sc.statements, "no target session mutation before admission")
	})
}

func TestQueryServiceMigrateToRejectsNonZeroFoundRowsForPreV29Target(t *testing.T) {
	cn := metadata.CNService{ServiceID: "s1", SQLAddress: "pipe"}
	runTestWithQueryService(t, cn, func(cc *clientConn, _ string) {
		targetRuntime := runtime.ServiceRuntime(cn.ServiceID)
		oldVersion, hadVersion := targetRuntime.GetGlobalVariables(runtime.MOProtocolVersion)
		targetRuntime.SetGlobalVariables(runtime.MOProtocolVersion, defines.MORPCVersion28)
		defer func() {
			if hadVersion {
				targetRuntime.SetGlobalVariables(runtime.MOProtocolVersion, oldVersion)
			} else {
				targetRuntime.SetGlobalVariables(runtime.MOProtocolVersion, defines.MORPCLatestVersion)
			}
		}()

		local, remote := net.Pipe()
		defer remote.Close()
		sc := &recordingMigrationServerConn{mockServerConn: newMockServerConn(local)}
		defer sc.Close()

		err := cc.migrateConnTo(sc, &pb.MigrateConnFromResponse{Principal: &pb.MigrateSessionPrincipal{},
			FoundRows:            11,
			LastInsertIDExported: true,
		})
		assert.ErrorContains(t, err, "cannot migrate non-zero FOUND_ROWS state to a pre-v29 target")
		assert.Empty(t, sc.statements)
	})
}

func TestQueryServiceMigrateToRejectsNonZeroLastInsertIDForPreV93Target(t *testing.T) {
	cn := metadata.CNService{ServiceID: "s1", SQLAddress: "pipe"}
	runTestWithQueryService(t, cn, func(cc *clientConn, _ string) {
		targetRuntime := runtime.ServiceRuntime(cn.ServiceID)
		oldVersion, hadVersion := targetRuntime.GetGlobalVariables(runtime.MOProtocolVersion)
		targetRuntime.SetGlobalVariables(runtime.MOProtocolVersion, defines.MORPCVersion92)
		defer func() {
			if hadVersion {
				targetRuntime.SetGlobalVariables(runtime.MOProtocolVersion, oldVersion)
			} else {
				targetRuntime.SetGlobalVariables(runtime.MOProtocolVersion, defines.MORPCLatestVersion)
			}
		}()

		local, remote := net.Pipe()
		defer remote.Close()
		sc := &recordingMigrationServerConn{mockServerConn: newMockServerConn(local)}
		defer sc.Close()

		err := cc.migrateConnTo(sc, &pb.MigrateConnFromResponse{Principal: &pb.MigrateSessionPrincipal{},
			LastInsertID:         13,
			LastInsertIDExported: true,
		})
		assert.ErrorContains(t, err, "cannot migrate non-zero LAST_INSERT_ID state to a pre-v93 target")
		assert.Empty(t, sc.statements)
	})
}

func TestQueryServiceMigrateToAllowsZeroFoundRowsForPreV22Target(t *testing.T) {
	cn := metadata.CNService{ServiceID: "s1", SQLAddress: "pipe"}
	runTestWithQueryService(t, cn, func(cc *clientConn, _ string) {
		targetRuntime := runtime.ServiceRuntime(cn.ServiceID)
		oldVersion, hadVersion := targetRuntime.GetGlobalVariables(runtime.MOProtocolVersion)
		targetRuntime.SetGlobalVariables(runtime.MOProtocolVersion, defines.MORPCVersion20)
		defer func() {
			if hadVersion {
				targetRuntime.SetGlobalVariables(runtime.MOProtocolVersion, oldVersion)
			} else {
				targetRuntime.SetGlobalVariables(runtime.MOProtocolVersion, defines.MORPCLatestVersion)
			}
		}()

		local, remote := net.Pipe()
		defer remote.Close()
		sc := &recordingMigrationServerConn{mockServerConn: newMockServerConn(local)}
		defer sc.Close()

		assert.NoError(t, cc.migrateConnTo(sc, &pb.MigrateConnFromResponse{
			Principal:                 &pb.MigrateSessionPrincipal{},
			UserDefinedVarsReplayable: true,
			SystemVariablesReplayable: true,
			LastAffectedRows:          7,
			LastInsertIDExported:      true,
		}))
		assert.Equal(t, []string{"/* cloud_nonuser */ set transferred=1;"}, sc.statements)
	})
}

func TestQueryServiceMigrateToCarriesTemporaryTables(t *testing.T) {
	cn := metadata.CNService{ServiceID: "s1", SQLAddress: "pipe"}
	tables := []*pb.MigrateTempTable{{
		Database: "d1", Alias: "tmp", PhysicalName: "__mo_tmp_source_d1_tmp",
	}}
	handler := func(ctx context.Context, req *pb.Request, resp *pb.Response, _ *morpc.Buffer) error {
		migration := req.MigrateConnToRequest
		if migration == nil {
			return moerr.NewInternalError(ctx, "bad request")
		}
		assert.Equal(t, tables, migration.TempTables)
		resp.MigrateConnToResponse = &pb.MigrateConnToResponse{PrincipalVerified: true, Success: true}
		return nil
	}
	runTestWithQueryServiceHandler(t, cn, handler, func(cc *clientConn, _ string) {
		local, remote := net.Pipe()
		defer remote.Close()
		sc := &recordingMigrationServerConn{mockServerConn: newMockServerConn(local)}
		defer sc.Close()

		require.NoError(t, cc.migrateConnTo(sc, &pb.MigrateConnFromResponse{
			Principal:                 &pb.MigrateSessionPrincipal{},
			UserDefinedVarsReplayable: true,
			SystemVariablesReplayable: true,
			TempTables:                tables,
			LastInsertIDExported:      true,
		}))
		assert.Equal(t, []string{"/* cloud_nonuser */ set transferred=1;"}, sc.statements)
	})
}

func TestQueryServiceMigrateToRejectsTemporaryTablesForPreV38Target(t *testing.T) {
	cn := metadata.CNService{ServiceID: "s1", SQLAddress: "pipe"}
	runTestWithQueryService(t, cn, func(cc *clientConn, _ string) {
		targetRuntime := runtime.ServiceRuntime(cn.ServiceID)
		oldVersion, hadVersion := targetRuntime.GetGlobalVariables(runtime.MOProtocolVersion)
		targetRuntime.SetGlobalVariables(runtime.MOProtocolVersion, defines.MORPCVersion36)
		defer func() {
			if hadVersion {
				targetRuntime.SetGlobalVariables(runtime.MOProtocolVersion, oldVersion)
			} else {
				targetRuntime.SetGlobalVariables(runtime.MOProtocolVersion, defines.MORPCLatestVersion)
			}
		}()

		local, remote := net.Pipe()
		defer remote.Close()
		sc := &recordingMigrationServerConn{mockServerConn: newMockServerConn(local)}
		defer sc.Close()

		err := cc.migrateConnTo(sc, &pb.MigrateConnFromResponse{Principal: &pb.MigrateSessionPrincipal{},
			TempTables: []*pb.MigrateTempTable{{
				Database: "d1", Alias: "tmp", PhysicalName: "__mo_tmp_source_d1_tmp",
			}},
			LastInsertIDExported: true,
		})
		assert.ErrorContains(t, err, "cannot migrate temporary tables to a pre-v38 target")
		assert.Empty(t, sc.statements)
	})
}

func TestSetPacketCaptureMigration(t *testing.T) {
	const limit = defaultBufLen + defaultExtraBufLen
	cn := metadata.CNService{ServiceID: "s1", SQLAddress: "pipe"}
	runTestWithQueryService(t, cn, func(cc *clientConn, _ string) {
		for _, size := range []int{2059, limit, limit + 1} {
			t.Run(fmt.Sprint(size), func(t *testing.T) {
				cc.migration = migration{}
				cc.tun = newTunnel(t.Context(), runtime.DefaultRuntime().Logger(), nil)
				defer cc.tun.Close()
				const stmt = "set autocommit = 0"
				sql := stmt + strings.Repeat(" ", size-preRecvLen-len(stmt))
				wire := makeSimplePacket(sql)
				// Exactly the tracking prefix is available on the first TCP read.
				reader := io.MultiReader(bytes.NewReader(wire[:11]), bytes.NewReader(wire[11:]))
				forwardClientCommand(t, cc, reader, wire)
				require.Empty(t, cc.migration.setVarStmts)
				cc.tun.trackServerResponse(makeOKPacket(8))

				local, remote := net.Pipe()
				defer remote.Close()
				sc := &recordingMigrationServerConn{mockServerConn: newMockServerConn(local)}
				defer sc.Close()
				info := &pb.MigrateConnFromResponse{
					Principal: &pb.MigrateSessionPrincipal{}, UserDefinedVarsReplayable: true, SystemVariablesReplayable: true, LastInsertIDExported: true, LastAffectedRows: 7,
				}
				if size <= limit {
					require.Equal(t, []string{sql}, cc.migration.setVarStmts)
					require.Equal(t, []string{sql}, cc.migration.systemSetVarStmts)
					require.NoError(t, cc.migrateConnTo(sc, info))
					require.Equal(t, []string{"/* cloud_nonuser */ set transferred=1;", sql}, sc.statements)
					return
				}
				require.Empty(t, cc.migration.setVarStmts)
				require.Empty(t, cc.migration.systemSetVarStmts)
				// A later OK cannot fill a gap in either journal.
				trackSetForTest(t, cc, "set time_zone = '+01:00'")
				cc.tun.trackServerResponse(makeOKPacket(8))
				require.ErrorIs(t, cc.migrateConnTo(sc, info), moerr.GetOkExpectedNotSafeToStartTransfer())
				info.UserDefinedVarsExported = true
				require.ErrorIs(t, cc.migrateConnTo(sc, info), moerr.GetOkExpectedNotSafeToStartTransfer())
				info.UserDefinedVarsExported, info.SystemVariablesExported = false, true
				require.ErrorIs(t, cc.migrateConnTo(sc, info), moerr.GetOkExpectedNotSafeToStartTransfer())
				require.Empty(t, sc.statements)
				info.UserDefinedVarsExported = true
				require.NoError(t, cc.migrateConnTo(sc, info))
				require.Equal(t, []string{"/* cloud_nonuser */ set transferred=1;"}, sc.statements)
			})
		}
	})
}

func TestRejectedSetMigration(t *testing.T) {
	cc := &clientConn{tun: &tunnel{}}
	trackSetForTest(t, cc, "set names latin1")
	require.Empty(t, cc.migration.setVarStmts)
	cc.tun.trackServerResponse([]byte{4, 0, 0, 1, 0xff, 0x5b, 4, 'x'})
	require.False(t, cc.tun.hasUntransferableClientState())
	require.Empty(t, cc.migration.systemSetVarStmts)
	require.True(t, cc.tun.journalIncomplete.Load())
}

func TestSuccessfulSetMigrationOrder(t *testing.T) {
	const mode = "SET sql_mode='NO_BACKSLASH_ESCAPES'"
	const hints = "SET optimizer_hints='a,b'"
	const mixed = "SET @dir='C:/', sql_select_limit=7, @color='#fff'"
	cn := metadata.CNService{ServiceID: "s1", SQLAddress: "pipe"}
	handler := func(ctx context.Context, req *pb.Request, resp *pb.Response, _ *morpc.Buffer) error {
		assert.Equal(t, []string{
			"set autocommit=1", "set time_zone = '+01:00'",
			mode, hints, "set sql_select_limit=7",
		}, req.MigrateConnToRequest.SetVarStmts)
		resp.MigrateConnToResponse = &pb.MigrateConnToResponse{PrincipalVerified: true, Success: true}
		return nil
	}
	runTestWithQueryServiceHandler(t, cn, handler, func(cc *clientConn, _ string) {
		cc.tun = &tunnel{}
		trackSetForTest(t, cc, "set autocommit=1")
		require.Empty(t, cc.migration.setVarStmts)
		cc.tun.trackServerResponse([]byte{7, 0, 0, 1, 0, 0, 0, 2, 0, 0, 0})
		require.Equal(t, []string{"set autocommit=1"}, cc.migration.setVarStmts)
		for _, stmt := range []string{
			"set @skip=1, time_zone = '+01:00'",
			mode, hints, mode, mixed,
		} {
			trackSetForTest(t, cc, stmt)
			cc.tun.trackServerResponse(makeOKPacket(8))
		}
		require.False(t, cc.tun.journalIncomplete.Load())
		local, remote := net.Pipe()
		defer remote.Close()
		sc := &recordingMigrationServerConn{mockServerConn: newMockServerConn(local)}
		defer sc.Close()
		info := &pb.MigrateConnFromResponse{Principal: &pb.MigrateSessionPrincipal{}, UserDefinedVarsReplayable: true, SystemVariablesReplayable: true, UserDefinedVarsExported: true, UserLevelLockReleaseSupported: true, LastInsertIDExported: true}
		require.NoError(t, cc.migrateConnTo(sc, info))
	})
}

func TestLegacySetMigrationPreservesDependencies(t *testing.T) {
	const (
		emptyMode     = "SET sql_mode=''"
		ansiMode      = "SET sql_mode='ANSI_QUOTES'"
		wait100       = "SET wait_timeout=100"
		wait200       = "SET wait_timeout=200"
		readWait      = "SET interactive_timeout=@@session.wait_timeout"
		computedWait  = "SET wait_timeout=100+100"
		readZone      = "SET time_zone=@tz"
		defaultColl   = "SET default_collation_for_utf8mb4='utf8mb4_general_ci'"
		implicitNames = "SET NAMES utf8mb4"
		defaultNames  = "SET NAMES DEFAULT"
		serverCollA   = "SET GLOBAL collation_server='utf8mb4_general_ci'"
		serverCollB   = "SET GLOBAL collation_server='utf8mb4_0900_ai_ci'"
		migrationInit = "/* cloud_nonuser */ set transferred=1;"
	)
	cn := metadata.CNService{ServiceID: "s1", SQLAddress: "pipe"}
	runTestWithQueryService(t, cn, func(cc *clientConn, _ string) {
		for _, tc := range []struct {
			name                    string
			source, raw, systemOnly []string
			needsSnapshot           bool
		}{
			{
				name:       "user variable read across equivalent mode",
				source:     []string{"SET @a=0", emptyMode, "SET @a=1", "SET @b=@a", emptyMode, "SET @a=1"},
				raw:        []string{"SET @a=0", emptyMode, "SET @a=1", "SET @b=@a", "SET @a=1"},
				systemOnly: []string{emptyMode},
			},
			{
				name:   "user variable read before a repeated write",
				source: []string{"SET @a=1", "SET @b=@a", "SET @a=2", "SET @a=1"},
				raw:    []string{"SET @a=1", "SET @b=@a", "SET @a=2", "SET @a=1"},
			},
			{
				name:          "system assignment reads a user variable",
				needsSnapshot: true,
				source:        []string{"SET @tz='+01:00'", readZone, "SET @tz='+02:00'", readZone},
				raw:           []string{"SET @tz='+01:00'", readZone, "SET @tz='+02:00'", readZone},
				systemOnly:    []string{readZone, readZone},
			},
			{
				name:          "system variable read across equivalent mode",
				needsSnapshot: true,
				source:        []string{ansiMode, wait100, wait200, readWait, "SET sql_mode='ANSI_QUOTES,ANSI_QUOTES'", wait200},
				raw:           []string{ansiMode, wait100, wait200, readWait, "SET sql_mode='ANSI_QUOTES,ANSI_QUOTES'", wait200},
				systemOnly:    []string{ansiMode, wait100, wait200, readWait, "SET sql_mode='ANSI_QUOTES,ANSI_QUOTES'", wait200},
			},
			{
				name:       "repeated computed RHS",
				source:     []string{computedWait, wait100, computedWait},
				raw:        []string{computedWait, wait100, computedWait},
				systemOnly: []string{computedWait, wait100, computedWait},
			},
			{
				name:          "implicit SET NAMES reads the default collation",
				needsSnapshot: true,
				source:        []string{defaultColl, implicitNames, implicitNames, defaultColl},
				raw:           []string{defaultColl, implicitNames, implicitNames, defaultColl},
				systemOnly:    []string{defaultColl, implicitNames, implicitNames, defaultColl},
			},
			{
				name:          "SET NAMES DEFAULT reads each intervening server collation",
				needsSnapshot: true,
				source:        []string{serverCollA, defaultNames, defaultNames, serverCollB, defaultNames, defaultNames},
			},
		} {
			t.Run(tc.name, func(t *testing.T) {
				cc.migration = migration{}
				cc.tun = &tunnel{}
				for _, stmt := range tc.source {
					trackSetForTest(t, cc, stmt)
					cc.tun.trackServerResponse(makeOKPacket(8))
				}
				require.Equal(t, tc.raw, cc.migration.setVarStmts)
				require.Equal(t, tc.systemOnly, cc.migration.systemSetVarStmts)

				local, remote := net.Pipe()
				defer remote.Close()
				sc := &recordingMigrationServerConn{mockServerConn: newMockServerConn(local)}
				defer sc.Close()
				info := &pb.MigrateConnFromResponse{
					Principal:                     &pb.MigrateSessionPrincipal{},
					LastAffectedRows:              7,
					LastInsertIDExported:          true,
					UserDefinedVarsReplayable:     true,
					SystemVariablesReplayable:     true,
					UserLevelLockReleaseSupported: true,
				}
				if tc.needsSnapshot {
					require.ErrorIs(t, cc.migrateConnTo(sc, info), moerr.GetOkExpectedNotSafeToStartTransfer())
					require.Empty(t, sc.statements)
					return
				}
				require.NoError(t, cc.migrateConnTo(sc, info))
				require.Equal(t, append([]string{migrationInit}, tc.raw...), sc.statements)
			})
		}
	})
}

func TestTransactionReadOnlyLegacySetJournal(t *testing.T) {
	for _, tc := range []struct {
		sql           string
		needsSnapshot bool
	}{
		{"SET SESSION transaction_read_only = DEFAULT", true},
		{"SET @@local.tx_read_only = 1 + 0", true},
		{"SET SESSION transaction_read_only = 1", false},
		{"SET SESSION tx_read_only = OFF", false},
	} {
		t.Run(tc.sql, func(t *testing.T) {
			cc := &clientConn{tun: &tunnel{}}
			trackSetForTest(t, cc, tc.sql)
			require.False(t, cc.tun.journalIncomplete.Load())
			cc.tun.trackServerResponse(makeOKPacket(8))
			require.Equal(t, tc.needsSnapshot, cc.tun.journalIncomplete.Load())
		})
	}
}

func TestLegacyMigrationRequiresSystemSnapshot(t *testing.T) {
	cn := metadata.CNService{ServiceID: "s1", SQLAddress: "pipe"}
	runTestWithQueryService(t, cn, func(cc *clientConn, _ string) {
		for _, sql := range []string{
			`SET @d='C:\', SESSION "transaction_read_only"=DEFAULT, @c='#fff'`,
			"SET SESSION TRANSACTION READ ONLY",
			"SET SESSION TRANSACTION READ WRITE",
			"SET TRANSACTION ISOLATION LEVEL READ COMMITTED",
			"SET @saved=@@global.transaction_read_only, SESSION transaction_read_only=0",
			"SET SESSION transaction_isolation=DEFAULT",
			"SET NAMES DEFAULT",
			"SET @marker=17, NAMES DEFAULT",
			"SET @@transaction_isolation='READ-COMMITTED'",
			"SET SESSION transaction_read_only=1",
		} {
			t.Run(sql, func(t *testing.T) {
				tun := newTunnel(t.Context(), runtime.DefaultRuntime().Logger(), nil)
				t.Cleanup(func() { require.NoError(t, tun.Close()) })
				cc.tun, cc.migration = tun, migration{}
				tun.cc = cc
				query := func(sql string) {
					wire := makeSimplePacket(sql)
					forwardClientCommand(t, cc, bytes.NewReader(wire), wire)
					tun.trackServerResponse(makeOKPacket(8))
				}
				switch sql {
				case "SET SESSION transaction_read_only=1":
					wire := makeSimplePacket(sql)
					wire[4] = byte(frontend.COM_STMT_PREPARE)
					forwardClientCommand(t, cc, bytes.NewReader(wire), wire)
					tun.trackServerResponse(makePrepareOKPacket(0, 0))
					require.False(t, tun.journalIncomplete.Load())
					wire = makeStmtCommandPacket(frontend.COM_STMT_EXECUTE, 1, 0, 1, 0, 0, 0)
					forwardClientCommand(t, cc, bytes.NewReader(wire), wire)
					require.True(t, tun.journalIncomplete.Load())
					tun.trackServerResponse(makeOKPacket(8))
					wire = makeStmtCommandPacket(frontend.COM_STMT_CLOSE, 1)
					forwardClientCommand(t, cc, bytes.NewReader(wire), wire)
					require.Empty(t, cc.migration.setVarStmts)
				default:
					query("SET sql_mode='ANSI_QUOTES,NO_BACKSLASH_ESCAPES'")
					query(sql)
				}
				require.True(t, tun.journalIncomplete.Load())
				require.False(t, tun.hasInFlightClientRequest())

				local, remote := net.Pipe()
				t.Cleanup(func() { _ = remote.Close() })
				sc := &recordingMigrationServerConn{mockServerConn: newMockServerConn(local)}
				t.Cleanup(func() { require.NoError(t, sc.Close()) })
				info := &pb.MigrateConnFromResponse{
					Principal: &pb.MigrateSessionPrincipal{}, UserDefinedVarsReplayable: true, SystemVariablesReplayable: true, LastInsertIDExported: true, LastAffectedRows: 7,
				}
				require.ErrorIs(t, cc.migrateConnTo(sc, info), moerr.GetOkExpectedNotSafeToStartTransfer())
				require.Empty(t, sc.statements)

				if sql == "SET @@transaction_isolation='READ-COMMITTED'" {
					query("START TRANSACTION")
					query("COMMIT")
					require.ErrorIs(t, cc.migrateConnTo(sc, info), moerr.GetOkExpectedNotSafeToStartTransfer())
					require.Empty(t, sc.statements)
				}

				info.UserDefinedVarsExported = true
				info.SystemVariablesExported = true
				require.NoError(t, cc.migrateConnTo(sc, info))
				require.Equal(t, []string{"/* cloud_nonuser */ set transferred=1;"}, sc.statements)

				wire := makePayloadPacket(0, byte(frontend.COM_RESET_CONNECTION))
				forwardClientCommand(t, cc, bytes.NewReader(wire), wire)
				tun.trackServerResponse(makeOKPacket(8))
				require.False(t, tun.journalIncomplete.Load())
			})
		}
	})
}

func TestLegacyMigrationRejectsInheritedReadOnlyWithoutReplayProof(t *testing.T) {
	cn := metadata.CNService{ServiceID: "s1", SQLAddress: "pipe"}
	runTestWithQueryService(t, cn, func(cc *clientConn, _ string) {
		targetRuntime := runtime.ServiceRuntime(cn.ServiceID)
		oldVersion, hadVersion := targetRuntime.GetGlobalVariables(runtime.MOProtocolVersion)
		t.Cleanup(func() {
			if hadVersion {
				targetRuntime.SetGlobalVariables(runtime.MOProtocolVersion, oldVersion)
			} else {
				targetRuntime.SetGlobalVariables(runtime.MOProtocolVersion, defines.MORPCLatestVersion)
			}
		})
		targetRuntime.SetGlobalVariables(runtime.MOProtocolVersion, defines.MORPCVersion21)
		local, remote := net.Pipe()
		t.Cleanup(func() { _ = remote.Close() })
		sc := &recordingMigrationServerConn{mockServerConn: newMockServerConn(local)}
		t.Cleanup(func() { require.NoError(t, sc.Close()) })
		info := &pb.MigrateConnFromResponse{
			Principal: &pb.MigrateSessionPrincipal{}, LastInsertIDExported: true, LastAffectedRows: 7,
			UserDefinedVarsExported: true, UserDefinedVarsReplayable: true, SystemVariablesExported: true,
		}
		require.ErrorContains(t, cc.migrateConnTo(sc, info), "complete raw replay")
		require.Empty(t, sc.statements)
		info.UserDefinedVarsExported, info.SystemVariablesExported = false, false
		require.ErrorContains(t, cc.migrateConnTo(sc, info), "complete raw replay")
		require.Empty(t, sc.statements)

		targetRuntime.SetGlobalVariables(runtime.MOProtocolVersion, defines.MORPCVersion22)
		info.UserDefinedVarsExported, info.SystemVariablesExported = true, true
		require.NoError(t, cc.migrateConnTo(sc, info))
		require.Equal(t, []string{"/* cloud_nonuser */ set transferred=1;"}, sc.statements)
	})
}

func TestSetJournalSQLModeEquivalentPoolInit(t *testing.T) {
	const first = "SET SESSION sql_mode='ANSI_QUOTES,NO_BACKSLASH_ESCAPES'"
	const reordered = "SET SESSION sql_mode='NO_BACKSLASH_ESCAPES ,ansi_quotes '"
	const duplicates = "SET SESSION sql_mode='ANSI_QUOTES,ANSI_QUOTES,NO_BACKSLASH_ESCAPES'"
	const scopedZone = "SET @@session.time_zone='+00:00'"
	for _, tc := range []struct {
		name        string
		stmts, want []string
	}{
		{"equivalent mode only", []string{first, reordered, duplicates}, []string{first}},
		{"equivalent mode and scoped time zone", []string{first, scopedZone, reordered, scopedZone, duplicates, scopedZone}, []string{first, scopedZone}},
		{"autocommit and scoped time zone", []string{"SET autocommit = 1", scopedZone}, []string{"SET autocommit = 1", scopedZone}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cc := &clientConn{tun: &tunnel{}}
			for range 50 {
				for _, stmt := range tc.stmts {
					trackSetForTest(t, cc, stmt)
					cc.tun.trackServerResponse(makeOKPacket(8))
				}
			}
			var wantBytes int
			for _, stmt := range tc.want {
				wantBytes += len(stmt)
			}
			require.Equal(t, tc.want, cc.migration.setVarStmts)
			require.Equal(t, tc.want, cc.migration.systemSetVarStmts)
			require.Equal(t, 2*wantBytes, cc.migration.journalBytes)
			require.False(t, cc.tun.journalIncomplete.Load())
		})
	}
}

func TestSetJournalLiteralPoolInitByteLimit(t *testing.T) {
	const mode = "SET @@session.sql_mode='NO_BACKSLASH_ESCAPES'"
	const zone = `SET time_zone="+00:00"`
	const names = "SET NAMES utf8mb4 COLLATE utf8mb4_unicode_ci"
	for _, tc := range []struct {
		name       string
		repeats    int
		stmts      []string
		systemOnly bool
	}{
		{"mode and double-quoted time zone", 600, []string{mode, zone}, true},
		{"mode and double-quoted time zone with colon assignment", 600, []string{mode, `SET time_zone:="+00:00"`}, true},
		{"explicit charset and collation", 800, []string{names}, true},
		{"implicit constant collation", 2000, []string{"SET NAMES latin1"}, true},
		{"charset request", 2000, []string{"SET CHARSET utf8mb4"}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cc := &clientConn{tun: &tunnel{}}
			for range tc.repeats {
				for _, stmt := range tc.stmts {
					trackSetForTest(t, cc, stmt)
					cc.tun.trackServerResponse(makeOKPacket(8))
				}
			}
			require.False(t, cc.migration.journalDropped)
			require.False(t, cc.tun.journalIncomplete.Load())
			require.Equal(t, tc.stmts, cc.migration.setVarStmts)
			var wantBytes int
			for _, stmt := range tc.stmts {
				wantBytes += len(stmt)
			}
			if tc.systemOnly {
				require.Equal(t, tc.stmts, cc.migration.systemSetVarStmts)
				wantBytes *= 2
			} else {
				require.Empty(t, cc.migration.systemSetVarStmts)
			}
			require.Equal(t, wantBytes, cc.migration.journalBytes)
		})
	}
}

func TestSetJournalIncompleteKeepsCharsetRepeats(t *testing.T) {
	const names = "SET NAMES DEFAULT"
	cc := &clientConn{tun: &tunnel{}}
	trackSetForTest(t, cc, names)
	cc.tun.trackServerResponse(makeOKPacket(8))
	trackSetForTest(t, cc, "SET time_zone='invalid'")
	cc.tun.trackServerResponse(makeErrPacket(8))
	trackSetForTest(t, cc, names)
	cc.tun.trackServerResponse(makeOKPacket(8))
	require.True(t, cc.tun.journalIncomplete.Load())
	require.Equal(t, []string{names, names}, cc.migration.setVarStmts)
	require.Equal(t, []string{names, names}, cc.migration.systemSetVarStmts)
	require.Equal(t, 4*len(names), cc.migration.journalBytes)
}

func TestSetJournalRejectedSQLMode(t *testing.T) {
	const valid = "SET SESSION sql_mode='ANSI_QUOTES,NO_BACKSLASH_ESCAPES'"
	const invalid = "NO_BACKSLASH_ESCAPES , ansi_quotes "
	_, err := frontend.CanonicalSQLMode(invalid)
	require.Error(t, err)

	cc := &clientConn{tun: &tunnel{}}
	trackSetForTest(t, cc, valid)
	cc.tun.trackServerResponse(makeOKPacket(8))
	trackSetForTest(t, cc, "SET SESSION sql_mode='"+invalid+"'")
	cc.tun.trackServerResponse(makeErrPacket(8))

	require.False(t, cc.tun.hasUntransferableClientState())
	require.True(t, cc.tun.journalIncomplete.Load())
	require.Equal(t, []string{valid}, cc.migration.setVarStmts)
	require.Equal(t, []string{valid}, cc.migration.systemSetVarStmts)
	require.Equal(t, 2*len(valid), cc.migration.journalBytes)
}

func TestQueryServiceMigrateToCarriesTypedUserVariables(t *testing.T) {
	cn := metadata.CNService{ServiceID: "s1", SQLAddress: "pipe"}
	handler := func(ctx context.Context, req *pb.Request, resp *pb.Response, _ *morpc.Buffer) error {
		migration := req.MigrateConnToRequest
		if migration == nil {
			return moerr.NewInternalError(ctx, "bad request")
		}
		assert.True(t, migration.UserDefinedVarsExported)
		assert.True(t, migration.UserDefinedVarsReplayable)
		assert.True(t, migration.SystemVariablesReplayable)
		assert.Len(t, migration.UserDefinedVars, 1)
		assert.Equal(t, "ts0", migration.UserDefinedVars[0].Name)
		assert.Equal(t, []string{"set time_zone = @ts0"}, migration.SetVarStmts)
		resp.MigrateConnToResponse = &pb.MigrateConnToResponse{PrincipalVerified: true, Success: true}
		return nil
	}
	runTestWithQueryServiceHandler(t, cn, handler, func(cc *clientConn, _ string) {
		c1, _ := net.Pipe()
		sc := newMockServerConn(c1)
		cc.migration.setVarStmts = []string{"set @ts0 = now()"}
		cc.migration.systemSetVarStmts = []string{"set time_zone = @ts0"}
		info := &pb.MigrateConnFromResponse{Principal: &pb.MigrateSessionPrincipal{},
			UserDefinedVarsExported:       true,
			UserDefinedVarsReplayable:     true,
			SystemVariablesReplayable:     true,
			UserLevelLockReleaseSupported: true,
			LastInsertIDExported:          true,
			UserDefinedVars: []*pb.MigrateUserDefinedVar{{
				Name:  "ts0",
				Value: &plan.Expr{Expr: &plan.Expr_Lit{Lit: &plan.Literal{Value: &plan.Literal_Sval{Sval: "stable-value"}}}},
			}},
		}
		assert.NoError(t, cc.migrateConnTo(sc, info))
	})
}

func TestQueryServiceMigrateToCarriesTypedSystemVariables(t *testing.T) {
	cn := metadata.CNService{ServiceID: "s1", SQLAddress: "pipe"}
	handler := func(ctx context.Context, req *pb.Request, resp *pb.Response, _ *morpc.Buffer) error {
		migration := req.MigrateConnToRequest
		if migration == nil {
			return moerr.NewInternalError(ctx, "bad request")
		}
		assert.True(t, migration.UserDefinedVarsExported)
		assert.True(t, migration.SystemVariablesExported)
		assert.Len(t, migration.SystemVariables, 1)
		assert.Equal(t, "sql_mode", migration.SystemVariables[0].Name)
		assert.Empty(t, migration.SetVarStmts)
		resp.MigrateConnToResponse = &pb.MigrateConnToResponse{PrincipalVerified: true, Success: true}
		return nil
	}
	runTestWithQueryServiceHandler(t, cn, handler, func(cc *clientConn, _ string) {
		c1, _ := net.Pipe()
		sc := newMockServerConn(c1)
		cc.migration.systemSetVarStmts = []string{"set sql_mode = @mode"}
		info := &pb.MigrateConnFromResponse{Principal: &pb.MigrateSessionPrincipal{},
			UserDefinedVarsExported:       true,
			SystemVariablesExported:       true,
			UserLevelLockReleaseSupported: true,
			LastInsertIDExported:          true,
			UserDefinedVars: []*pb.MigrateUserDefinedVar{{
				Name:  "mode",
				Value: &plan.Expr{Expr: &plan.Expr_Lit{Lit: &plan.Literal{Value: &plan.Literal_Sval{Sval: "PIPES_AS_CONCAT"}}}},
			}},
			SystemVariables: []*pb.MigrateSystemVariable{{
				Name:  "sql_mode",
				Value: &plan.Expr{Expr: &plan.Expr_Lit{Lit: &plan.Literal{Value: &plan.Literal_Sval{Sval: "ANSI_QUOTES"}}}},
			}},
		}
		assert.NoError(t, cc.migrateConnTo(sc, info))
	})
}

type recordingMigrationServerConn struct {
	*mockServerConn
	statements []string
}

func (s *recordingMigrationServerConn) ExecStmt(stmt internalStmt, resp chan<- []byte) (bool, error) {
	s.statements = append(s.statements, stmt.s)
	return s.mockServerConn.ExecStmt(stmt, resp)
}

func TestMigrationNeverReplaysGlobalSet(t *testing.T) {
	for _, tc := range []struct {
		name, sql string
		readOnly  int64
	}{
		{"standalone", "SET GLOBAL connect_timeout=30", 1},
		{"mixed", "SET SESSION transaction_read_only=0, GLOBAL connect_timeout=30", 0},
		{"qualified", "SET @@GLOBAL.connect_timeout=30", 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cluster := clusterservice.NewMOCluster("", nil, 0, clusterservice.WithDisableRefresh(),
				clusterservice.WithServices([]metadata.CNService{{ServiceID: "target", SQLAddress: "pipe", QueryAddress: "query"}}, nil))
			t.Cleanup(cluster.Close)
			var imports []*pb.MigrateConnToRequest
			var targetProtocol int64 = defines.MORPCVersion21
			var failImport bool
			client := &disconnectQueryClient{send: func(ctx context.Context, addr string, req *pb.Request) (*pb.Response, error) {
				require.Equal(t, "query", addr)
				switch req.CmdMethod {
				case pb.CmdMethod_GetProtocolVersion:
					return &pb.Response{GetProtocolVersion: &pb.GetProtocolVersionResponse{Version: targetProtocol}}, nil
				case pb.CmdMethod_MigrateConnTo:
					if !req.MigrateConnToRequest.VerifyPrincipalOnly {
						imports = append(imports, req.MigrateConnToRequest)
						if failImport {
							return nil, moerr.NewInternalError(ctx, "final import failed")
						}
					}
					return &pb.Response{MigrateConnToResponse: &pb.MigrateConnToResponse{Success: true, PrincipalVerified: true}}, nil
				default:
					return nil, moerr.NewInternalError(ctx, "unexpected migration RPC")
				}
			}}
			rawClient, closeClient := createNewClientConn(t)
			t.Cleanup(closeClient)
			cc := rawClient.(*clientConn)
			cc.moCluster, cc.queryClient = cluster, client
			cc.tun = &tunnel{}
			for _, sql := range []string{"SET SESSION transaction_read_only=1", tc.sql} {
				trackSetForTest(t, cc, sql)
				cc.tun.trackServerResponse(makeOKPacket(8))
			}
			require.True(t, cc.tun.journalIncomplete.Load())
			require.Empty(t, cc.migration.setVarStmts)
			require.Empty(t, cc.migration.systemSetVarStmts)

			local, remote := net.Pipe()
			t.Cleanup(func() { _ = remote.Close() })
			t.Cleanup(func() { _ = local.Close() })
			// A newer admin write is already visible on the target.
			connectTimeout, globalWrites := 60, 0
			sc := &recordingShortHandshakeServerConn{
				shortHandshakeServerConn: &shortHandshakeServerConn{mockServerConn: newMockServerConn(local)},
				execFn: func(stmt internalStmt) (bool, error) {
					require.Equal(t, cmdQuery, stmt.cmdType)
					if stmt.s == tc.sql {
						connectTimeout = 30
						globalWrites++
					}
					return true, nil
				},
			}
			info := &pb.MigrateConnFromResponse{
				Principal: &pb.MigrateSessionPrincipal{}, LastInsertIDExported: true,
				UserDefinedVarsReplayable: true, SystemVariablesReplayable: true,
			}
			require.ErrorIs(t, cc.migrateConnTo(sc, info), moerr.GetOkExpectedNotSafeToStartTransfer())
			require.Empty(t, sc.statements)
			info.UserDefinedVarsExported = true
			info.SystemVariablesExported = true
			info.SystemVariables = []*pb.MigrateSystemVariable{{
				Name: "transaction_read_only",
				Value: &plan.Expr{Expr: &plan.Expr_Lit{Lit: &plan.Literal{
					Value: &plan.Literal_I64Val{I64Val: tc.readOnly},
				}}},
			}}
			require.ErrorIs(t, cc.migrateConnTo(sc, info), moerr.GetOkExpectedNotSafeToStartTransfer())
			require.Empty(t, sc.statements)
			require.Empty(t, imports)

			targetProtocol = defines.MORPCVersion22
			require.NoError(t, cc.migrateConnTo(sc, info))
			failImport = true
			require.ErrorContains(t, cc.migrateConnTo(sc, info), "final import failed")
			require.Len(t, imports, 2)
			for _, req := range imports {
				require.True(t, req.UserDefinedVarsExported)
				require.True(t, req.SystemVariablesExported)
				require.Equal(t, info.SystemVariables, req.SystemVariables)
				require.Empty(t, req.SetVarStmts)
			}
			require.Equal(t, []internalStmt{
				{cmdType: cmdQuery, s: "/* cloud_nonuser */ set transferred=1;"},
				{cmdType: cmdQuery, s: "/* cloud_nonuser */ set transferred=1;"},
			}, sc.statements)
			require.Zero(t, globalWrites)
			require.Equal(t, 60, connectTimeout)
		})
	}
}

type migrationCandidateRouter struct {
	testRouter
	candidate ServerConn
}

func (r *migrationCandidateRouter) Connect(*CNServer, *frontend.Packet, *tunnel) (ServerConn, []byte, error) {
	return r.candidate, makeOKPacket(8), nil
}

func TestMigrationStopsAfterRejectedSQL(t *testing.T) {
	const (
		initSQL  = "/* cloud_nonuser */ set transferred=1;"
		firstSet = "SET SESSION transaction_read_only=0"
		lastSet  = "SET SESSION wait_timeout=200"
	)
	for _, tc := range []struct {
		name, failAt, wantError string
		transport               error
		cancel                  bool
		want                    []string
	}{
		{name: "initialization ERR", failAt: initSQL, wantError: "target rejected migration initialization", want: []string{initSQL}},
		{name: "SET ERR", failAt: firstSet, wantError: "target rejected migration SET replay", want: []string{initSQL, firstSet}},
		{name: "transport error", failAt: firstSet, transport: io.ErrUnexpectedEOF, want: []string{initSQL, firstSet}},
		{name: "cancellation", failAt: firstSet, transport: context.Canceled, cancel: true, want: []string{initSQL, firstSet}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cluster := clusterservice.NewMOCluster("", nil, 0, clusterservice.WithDisableRefresh(),
				clusterservice.WithServices([]metadata.CNService{{ServiceID: "target", SQLAddress: "pipe", QueryAddress: "query"}}, nil))
			t.Cleanup(cluster.Close)
			sourceState := &pb.MigrateConnFromResponse{
				Principal: &pb.MigrateSessionPrincipal{}, LastInsertIDExported: true,
				UserDefinedVarsReplayable: true, SystemVariablesReplayable: true,
				UserLevelLockReleaseSupported: true, PreparedStmtCursorsChecked: true, TempTableStateExported: true,
			}
			var preflight, imports int
			client := &disconnectQueryClient{send: func(ctx context.Context, _ string, req *pb.Request) (*pb.Response, error) {
				switch req.CmdMethod {
				case pb.CmdMethod_MigrateConnFrom:
					return &pb.Response{MigrateConnFromResponse: sourceState}, nil
				case pb.CmdMethod_MigrateConnTo:
					if req.MigrateConnToRequest.VerifyPrincipalOnly {
						preflight++
					} else {
						imports++
					}
					return &pb.Response{MigrateConnToResponse: &pb.MigrateConnToResponse{Success: true, PrincipalVerified: true}}, nil
				default:
					return nil, moerr.NewInternalError(ctx, "unexpected migration RPC")
				}
			}}
			rawClient, closeClient := createNewClientConn(t)
			t.Cleanup(closeClient)
			cc := rawClient.(*clientConn)
			cc.moCluster, cc.queryClient = cluster, client
			cc.migration.setVarStmts = []string{firstSet, lastSet}
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			local, remote := net.Pipe()
			t.Cleanup(func() { _ = remote.Close() })
			t.Cleanup(func() { _ = local.Close() })
			candidate := &recordingShortHandshakeServerConn{
				shortHandshakeServerConn: &shortHandshakeServerConn{mockServerConn: newMockServerConn(local)},
				execFn: func(stmt internalStmt) (bool, error) {
					if stmt.s != tc.failAt {
						return true, nil
					}
					if tc.cancel {
						cancel()
					}
					return false, tc.transport
				},
			}
			checkStatements := func() {
				var statements []string
				for _, stmt := range candidate.statements {
					require.Equal(t, cmdQuery, stmt.cmdType)
					statements = append(statements, stmt.s)
				}
				require.Equal(t, tc.want, statements)
				require.Zero(t, imports, "rejected SQL must stop before final import")
			}
			err := cc.migrateConnToContext(ctx, candidate, sourceState)
			if tc.transport != nil {
				require.ErrorIs(t, err, tc.transport)
			} else {
				require.ErrorContains(t, err, tc.wantError)
			}
			require.Equal(t, 1, preflight)
			checkStatements()
			if tc.cancel {
				return
			}

			// Exercise the candidate owner too. A failed transfer closes the
			// candidate and keeps the original tunnel endpoint usable.
			candidate.statements = nil
			cc.router = &migrationCandidateRouter{testRouter: testRouter{mod: routerReturnErrSecondTime}, candidate: candidate}
			tun := newTunnel(ctx, cc.log, cc.counterSet)
			t.Cleanup(func() { require.NoError(t, tun.Close()) })
			cc.tun, tun.cc = tun, cc
			source, peer := net.Pipe()
			t.Cleanup(func() { _ = peer.Close() })
			sourceConn := newMockServerConn(source)
			tun.mu.sc = sourceConn
			tun.mu.serverConn = newMySQLConn(connServerName, source, 0, tun.reqC, tun.respC, false, sourceConn.ConnID())
			require.Error(t, tun.doReplaceConnection(ctx, false, transferByRebalance))
			require.Equal(t, 2, preflight)
			checkStatements()
			require.Equal(t, 1, candidate.closeCount)
			require.Same(t, sourceConn, tun.mu.sc)
			require.NoError(t, source.SetReadDeadline(time.Now().Add(defaultTransferTimeout)))
			writeResult := make(chan error, 1)
			go func() {
				_, err := peer.Write([]byte{0x42})
				writeResult <- err
			}()
			var result [1]byte
			_, err = io.ReadFull(tun.mu.sc.RawConn(), result[:])
			require.NoError(t, err)
			require.NoError(t, <-writeResult)
			require.Equal(t, [1]byte{0x42}, result)
		})
	}
}

func TestQueryServiceMigrateToFallsBackForPreV22Target(t *testing.T) {
	cn := metadata.CNService{ServiceID: "s1", SQLAddress: "pipe"}
	handler := func(ctx context.Context, req *pb.Request, resp *pb.Response, _ *morpc.Buffer) error {
		migration := req.MigrateConnToRequest
		if migration == nil {
			return moerr.NewInternalError(ctx, "bad request")
		}
		if migration.UserDefinedVarsExported {
			assert.True(t, migration.SystemVariablesExported)
			assert.Empty(t, migration.SetVarStmts)
			if assert.Len(t, migration.UserDefinedVars, 1) {
				assert.Equal(t, "x", migration.UserDefinedVars[0].Name)
				assert.Equal(t, int64(2), migration.UserDefinedVars[0].Value.GetLit().GetI64Val())
			}
		} else {
			assert.False(t, migration.SystemVariablesExported)
			assert.Empty(t, migration.UserDefinedVars)
			assert.Empty(t, migration.SystemVariables)
		}
		resp.MigrateConnToResponse = &pb.MigrateConnToResponse{PrincipalVerified: true, Success: true}
		return nil
	}
	runTestWithQueryServiceHandler(t, cn, handler, func(cc *clientConn, _ string) {
		targetRuntime := runtime.ServiceRuntime(cn.ServiceID)
		oldVersion, hadVersion := targetRuntime.GetGlobalVariables(runtime.MOProtocolVersion)
		targetRuntime.SetGlobalVariables(runtime.MOProtocolVersion, defines.MORPCVersion20)
		defer func() {
			if hadVersion {
				targetRuntime.SetGlobalVariables(runtime.MOProtocolVersion, oldVersion)
			} else {
				targetRuntime.SetGlobalVariables(runtime.MOProtocolVersion, defines.MORPCLatestVersion)
			}
		}()

		local, remote := net.Pipe()
		defer remote.Close()
		sc := &recordingMigrationServerConn{mockServerConn: newMockServerConn(local)}
		defer sc.Close()
		cc.migration.setVarStmts = []string{"set @mode = 'PIPES_AS_CONCAT'"}
		info := &pb.MigrateConnFromResponse{Principal: &pb.MigrateSessionPrincipal{},
			UserDefinedVarsExported:   true,
			SystemVariablesExported:   true,
			UserDefinedVarsReplayable: true,
			SystemVariablesReplayable: true,
			LastInsertIDExported:      true,
		}
		assert.NoError(t, cc.migrateConnTo(sc, info))
		assert.Equal(t, []string{
			"/* cloud_nonuser */ set transferred=1;",
			"set @mode = 'PIPES_AS_CONCAT'",
		}, sc.statements)

		// Even two snapshots require a complete raw journal on a pre-v22 target.
		cc.tun = newTunnel(t.Context(), runtime.DefaultRuntime().Logger(), nil)
		defer cc.tun.Close()
		trackSetForTest(t, cc, "SET @x=1")
		cc.tun.trackServerResponse(makeOKPacket(8))
		wire := makeSimplePacket(`/* ANSI_QUOTES */ SET @x=2, "no_such_system_variable"=1`)
		forwardClientCommand(t, cc, bytes.NewReader(wire), wire)
		require.True(t, cc.tun.journalIncomplete.Load())
		cc.tun.trackServerResponse(makeErrPacket(8))
		info.UserDefinedVars = []*pb.MigrateUserDefinedVar{{Name: "x", Value: &plan.Expr{Expr: &plan.Expr_Lit{Lit: &plan.Literal{Value: &plan.Literal_I64Val{I64Val: 2}}}}}}
		require.ErrorIs(t, cc.migrateConnTo(sc, info), moerr.GetOkExpectedNotSafeToStartTransfer())
		require.Len(t, sc.statements, 2)
		targetRuntime.SetGlobalVariables(runtime.MOProtocolVersion, defines.MORPCVersion22)
		info.SystemVariablesExported = false
		require.ErrorIs(t, cc.migrateConnTo(sc, info), moerr.GetOkExpectedNotSafeToStartTransfer())
		info.SystemVariablesExported, info.UserDefinedVarsExported = true, false
		require.ErrorIs(t, cc.migrateConnTo(sc, info), moerr.GetOkExpectedNotSafeToStartTransfer())
		info.UserDefinedVarsExported = true
		require.NoError(t, cc.migrateConnTo(sc, info))
		require.Equal(t, []string{"/* cloud_nonuser */ set transferred=1;"}, sc.statements[2:])
	})
}

func TestQueryServiceMigrateToAllowsOversizedSystemSnapshotForPreV22Target(t *testing.T) {
	cn := metadata.CNService{ServiceID: "s1", SQLAddress: "pipe"}
	runTestWithQueryService(t, cn, func(cc *clientConn, _ string) {
		targetRuntime := runtime.ServiceRuntime(cn.ServiceID)
		oldVersion, hadVersion := targetRuntime.GetGlobalVariables(runtime.MOProtocolVersion)
		targetRuntime.SetGlobalVariables(runtime.MOProtocolVersion, defines.MORPCVersion20)
		defer func() {
			if hadVersion {
				targetRuntime.SetGlobalVariables(runtime.MOProtocolVersion, oldVersion)
			} else {
				targetRuntime.SetGlobalVariables(runtime.MOProtocolVersion, defines.MORPCLatestVersion)
			}
		}()

		local, remote := net.Pipe()
		defer remote.Close()
		sc := &recordingMigrationServerConn{mockServerConn: newMockServerConn(local)}
		defer sc.Close()
		cc.migration.setVarStmts = []string{"set optimizer_hints = 'legacy'"}
		info := &pb.MigrateConnFromResponse{
			Principal:                       &pb.MigrateSessionPrincipal{},
			UserDefinedVarsReplayable:       true,
			LastAffectedRows:                7,
			SystemVariablesSnapshotTooLarge: true,
			SystemVariablesReplayable:       true,
			UserLevelLockReleaseSupported:   true,
			LastInsertIDExported:            true,
		}
		assert.NoError(t, cc.migrateConnTo(sc, info))
		assert.Equal(t, []string{
			"/* cloud_nonuser */ set transferred=1;",
			"set optimizer_hints = 'legacy'",
		}, sc.statements)
	})
}

func TestQueryServiceMigrateToRejectsOversizedSystemSnapshotForV22Target(t *testing.T) {
	cn := metadata.CNService{ServiceID: "s1", SQLAddress: "pipe"}
	runTestWithQueryService(t, cn, func(cc *clientConn, _ string) {
		local, remote := net.Pipe()
		defer remote.Close()
		sc := &recordingMigrationServerConn{mockServerConn: newMockServerConn(local)}
		defer sc.Close()
		info := &pb.MigrateConnFromResponse{Principal: &pb.MigrateSessionPrincipal{},
			LastAffectedRows:                7,
			SystemVariablesSnapshotTooLarge: true,
			SystemVariablesReplayable:       true,
			UserLevelLockReleaseSupported:   true,
			LastInsertIDExported:            true,
		}
		err := cc.migrateConnTo(sc, info)
		assert.ErrorContains(t, err, "snapshot exceeds the connection migration size limit")
		assert.Empty(t, sc.statements)
	})
}

func TestQueryServiceMigrateToRejectsOversizedUserSnapshotForV22Target(t *testing.T) {
	cn := metadata.CNService{ServiceID: "s1", SQLAddress: "pipe"}
	runTestWithQueryService(t, cn, func(cc *clientConn, _ string) {
		local, remote := net.Pipe()
		defer remote.Close()
		sc := &recordingMigrationServerConn{mockServerConn: newMockServerConn(local)}
		defer sc.Close()
		info := &pb.MigrateConnFromResponse{Principal: &pb.MigrateSessionPrincipal{},
			LastAffectedRows:                7,
			UserDefinedVarsSnapshotTooLarge: true,
			UserDefinedVarsReplayable:       true,
			UserLevelLockReleaseSupported:   true,
			LastInsertIDExported:            true,
		}
		err := cc.migrateConnTo(sc, info)
		assert.ErrorContains(t, err, "typed user variables because the snapshot exceeds")
		assert.Empty(t, sc.statements)
	})
}

func TestQueryServiceMigrateToRejectsUnreplayableTypedStateForPreV22Target(t *testing.T) {
	cn := metadata.CNService{ServiceID: "s1", SQLAddress: "pipe"}
	runTestWithQueryService(t, cn, func(cc *clientConn, _ string) {
		targetRuntime := runtime.ServiceRuntime(cn.ServiceID)
		oldVersion, hadVersion := targetRuntime.GetGlobalVariables(runtime.MOProtocolVersion)
		targetRuntime.SetGlobalVariables(runtime.MOProtocolVersion, defines.MORPCVersion20)
		defer func() {
			if hadVersion {
				targetRuntime.SetGlobalVariables(runtime.MOProtocolVersion, oldVersion)
			} else {
				targetRuntime.SetGlobalVariables(runtime.MOProtocolVersion, defines.MORPCLatestVersion)
			}
		}()

		local, remote := net.Pipe()
		defer remote.Close()
		sc := &recordingMigrationServerConn{mockServerConn: newMockServerConn(local)}
		defer sc.Close()
		info := &pb.MigrateConnFromResponse{Principal: &pb.MigrateSessionPrincipal{},
			UserDefinedVarsExported:       true,
			UserDefinedVarsReplayable:     false,
			UserDefinedVars:               []*pb.MigrateUserDefinedVar{{Name: "v"}},
			UserLevelLockReleaseSupported: true,
			LastInsertIDExported:          true,
		}
		err := cc.migrateConnTo(sc, info)
		assert.ErrorContains(t, err, "complete raw replay")
		assert.Empty(t, sc.statements)
	})
}

func TestQueryServiceMigrateToRejectsUnreplayableTypedSystemStateForPreV22Target(t *testing.T) {
	cn := metadata.CNService{ServiceID: "s1", SQLAddress: "pipe"}
	runTestWithQueryService(t, cn, func(cc *clientConn, _ string) {
		targetRuntime := runtime.ServiceRuntime(cn.ServiceID)
		oldVersion, hadVersion := targetRuntime.GetGlobalVariables(runtime.MOProtocolVersion)
		targetRuntime.SetGlobalVariables(runtime.MOProtocolVersion, defines.MORPCVersion20)
		defer func() {
			if hadVersion {
				targetRuntime.SetGlobalVariables(runtime.MOProtocolVersion, oldVersion)
			} else {
				targetRuntime.SetGlobalVariables(runtime.MOProtocolVersion, defines.MORPCLatestVersion)
			}
		}()

		local, remote := net.Pipe()
		defer remote.Close()
		sc := &recordingMigrationServerConn{mockServerConn: newMockServerConn(local)}
		defer sc.Close()
		info := &pb.MigrateConnFromResponse{Principal: &pb.MigrateSessionPrincipal{},
			SystemVariablesExported:       true,
			SystemVariablesReplayable:     false,
			SystemVariables:               []*pb.MigrateSystemVariable{{Name: "optimizer_hints"}},
			UserLevelLockReleaseSupported: true,
			LastInsertIDExported:          true,
		}
		err := cc.migrateConnTo(sc, info)
		assert.ErrorContains(t, err, "complete raw replay")
		assert.Empty(t, sc.statements)
	})
}

func TestQueryServiceMigrateToReplaysRawUserStateWhenTypedUserSnapshotMissing(t *testing.T) {
	cn := metadata.CNService{ServiceID: "s1", SQLAddress: "pipe"}
	handler := func(ctx context.Context, req *pb.Request, resp *pb.Response, _ *morpc.Buffer) error {
		migration := req.MigrateConnToRequest
		if migration == nil {
			return moerr.NewInternalError(ctx, "bad request")
		}
		assert.False(t, migration.UserDefinedVarsExported)
		assert.True(t, migration.SystemVariablesExported)
		assert.Empty(t, migration.SetVarStmts)
		resp.MigrateConnToResponse = &pb.MigrateConnToResponse{PrincipalVerified: true, Success: true}
		return nil
	}
	runTestWithQueryServiceHandler(t, cn, handler, func(cc *clientConn, _ string) {
		local, remote := net.Pipe()
		defer remote.Close()
		sc := &recordingMigrationServerConn{mockServerConn: newMockServerConn(local)}
		defer sc.Close()
		cc.migration.setVarStmts = []string{"set @mode = 'PIPES_AS_CONCAT'"}
		info := &pb.MigrateConnFromResponse{
			Principal:                 &pb.MigrateSessionPrincipal{},
			UserDefinedVarsReplayable: true,
			SystemVariablesReplayable: true,
			SystemVariablesExported:   true,
			LastInsertIDExported:      true,
		}
		assert.NoError(t, cc.migrateConnTo(sc, info))
		assert.Equal(t, []string{
			"/* cloud_nonuser */ set transferred=1;",
			"set @mode = 'PIPES_AS_CONCAT'",
		}, sc.statements)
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
		resp.MigrateConnToResponse = &pb.MigrateConnToResponse{PrincipalVerified: true, Success: true}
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
		err := cc.migrateConnToContext(ctx, sc, &pb.MigrateConnFromResponse{
			Principal:                 &pb.MigrateSessionPrincipal{},
			UserDefinedVarsReplayable: true,
			SystemVariablesReplayable: true,
			LastInsertIDExported:      true,
		})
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
		resp.MigrateConnToResponse = &pb.MigrateConnToResponse{PrincipalVerified: true, Success: true}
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
			result <- cc.migrateConnToContext(ctx, sc, &pb.MigrateConnFromResponse{
				Principal:                 &pb.MigrateSessionPrincipal{},
				UserDefinedVarsReplayable: true,
				SystemVariablesReplayable: true,
				LastInsertIDExported:      true,
			})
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
	cluster := clusterservice.NewMOCluster("", nil, 0,
		clusterservice.WithDisableRefresh(),
		clusterservice.WithServices([]metadata.CNService{{ServiceID: "replay", SQLAddress: "pipe", QueryAddress: "query"}}, nil))
	defer cluster.Close()
	preflights := 0
	client := &disconnectQueryClient{send: func(ctx context.Context, addr string, req *pb.Request) (*pb.Response, error) {
		preflights++
		if addr != "query" || req.MigrateConnToRequest == nil || !req.MigrateConnToRequest.VerifyPrincipalOnly {
			return nil, moerr.NewInternalError(ctx, "expected identity preflight before blocked replay")
		}
		return &pb.Response{MigrateConnToResponse: &pb.MigrateConnToResponse{Success: true, PrincipalVerified: true}}, nil
	}}
	cc := &clientConn{moCluster: cluster, queryClient: client}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	result := make(chan error, 1)
	go func() {
		result <- cc.migrateConnToContext(ctx, blocked, &pb.MigrateConnFromResponse{
			Principal:                 &pb.MigrateSessionPrincipal{},
			UserDefinedVarsReplayable: true,
			SystemVariablesReplayable: true,
			LastInsertIDExported:      true,
		})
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
		require.Equal(t, 1, preflights, "canceled replay must not start final import")
		require.Equal(t, 1, client.released)
	case <-time.After(time.Second):
		t.Fatal("migration replay ignored transfer cancellation")
	}
}

type migrationUserLockQueryClient struct {
	userLevelLocks                []*pb.UserLevelLock
	userLevelLockReleaseSupported bool
	prepareStmts                  []*pb.PrepareStmt
	migrateToPrepareStmts         []*pb.PrepareStmt
	migrateFromErr                error
	preparedStmtLongDataChecked   bool
	omitPreparedStmtCursorsCheck  bool
	omitTempTableState            bool
	omitLastInsertIDState         bool
	releaseCount                  int
}

func (c *migrationUserLockQueryClient) ServiceID() string {
	return "s1"
}

func (c *migrationUserLockQueryClient) SendMessage(ctx context.Context, address string, req *pb.Request) (*pb.Response, error) {
	switch req.CmdMethod {
	case pb.CmdMethod_MigrateConnFrom:
		if c.migrateFromErr != nil {
			return nil, c.migrateFromErr
		}
		return &pb.Response{MigrateConnFromResponse: &pb.MigrateConnFromResponse{
			Principal:                     &pb.MigrateSessionPrincipal{},
			UserDefinedVarsReplayable:     true,
			SystemVariablesReplayable:     true,
			DB:                            "d1",
			PrepareStmts:                  append([]*pb.PrepareStmt(nil), c.prepareStmts...),
			UserLevelLocks:                c.userLevelLocks,
			UserLevelLockReleaseSupported: c.userLevelLockReleaseSupported,
			PreparedStmtLongDataChecked:   c.preparedStmtLongDataChecked,
			PreparedStmtCursorsChecked:    !c.omitPreparedStmtCursorsCheck,
			TempTableStateExported:        !c.omitTempTableState,
			LastInsertIDExported:          !c.omitLastInsertIDState,
		}}, nil
	case pb.CmdMethod_MigrateConnTo:
		c.migrateToPrepareStmts = append(
			[]*pb.PrepareStmt(nil), req.MigrateConnToRequest.PrepareStmts...)
		return &pb.Response{MigrateConnToResponse: &pb.MigrateConnToResponse{PrincipalVerified: true, Success: true}}, nil
	default:
		return nil, moerr.NewInternalError(ctx, "unexpected request")
	}
}

func TestMigrateConnFromRejectsOldCNWithoutCursorAttestation(t *testing.T) {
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
	client := cc.(*clientConn)
	queryClient := &migrationUserLockQueryClient{omitPreparedStmtCursorsCheck: true}
	client.queryClient = queryClient
	client.moCluster = cluster

	// Do not rely on a Proxy tunnel or a cursor-status inference: an old CN
	// cannot attest to either the presence or the absence of cursor state.
	_, err := client.migrateConnFromContext(context.Background(), "pipe")
	require.True(t, moerr.IsMoErrCode(err, moerr.OkExpectedNotSafeToStartTransfer))
	require.Equal(t, 1, queryClient.releaseCount)

	queryClient.omitPreparedStmtCursorsCheck = false
	resp, err := client.migrateConnFromContext(context.Background(), "pipe")
	require.NoError(t, err)
	require.True(t, resp.PreparedStmtCursorsChecked)
}

func TestMigrateConnFromRejectsMissingLastInsertIDSnapshot(t *testing.T) {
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
	queryClient := &migrationUserLockQueryClient{omitLastInsertIDState: true}
	ccc.queryClient = queryClient
	ccc.moCluster = cluster

	_, err := ccc.migrateConnFromContext(context.Background(), "pipe")
	require.True(t, moerr.IsMoErrCode(err, moerr.OkExpectedNotSafeToStartTransfer))
	require.Equal(t, 1, queryClient.releaseCount)
}

func TestMigrateConnFromReblocksLongDataRejectedByOldCN(t *testing.T) {
	cn := metadata.CNService{ServiceID: "s1", SQLAddress: "pipe", QueryAddress: "query"}
	cluster := clusterservice.NewMOCluster(
		"",
		nil,
		0,
		clusterservice.WithDisableRefresh(),
		clusterservice.WithServices([]metadata.CNService{cn}, nil))
	defer cluster.Close()

	for _, test := range []struct {
		name             string
		queryClient      *migrationUserLockQueryClient
		wantReleaseCount int
	}{
		{
			name: "current CN reports staged data",
			queryClient: &migrationUserLockQueryClient{
				migrateFromErr: moerr.GetOkExpectedNotSafeToStartTransfer(),
			},
		},
		{
			name:             "older CN lacks authoritative check",
			queryClient:      &migrationUserLockQueryClient{},
			wantReleaseCount: 1,
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			tun := &tunnel{}
			tun.trackClientRequest(makeStmtCommandPacket(
				frontend.COM_STMT_SEND_LONG_DATA, 41, 0, 0, 'x'))
			tun.trackClientRequest(makeSimplePacket("select 1"))
			tun.trackServerResponse(makeOKPacket(8))
			require.False(t, tun.hasUntransferableClientState())

			cc, closeFn := createNewClientConn(t)
			defer closeFn()
			ccc := cc.(*clientConn)
			ccc.tun = tun
			ccc.queryClient = test.queryClient
			ccc.moCluster = cluster

			_, err := ccc.migrateConnFromContext(context.Background(), "pipe")
			require.Error(t, err)
			require.True(t, moerr.IsMoErrCode(err, moerr.OkExpectedNotSafeToStartTransfer))
			require.True(t, tun.hasUntransferableClientState(),
				"the old CN did not prove staged data absent, so another response fence is required")
			require.Equal(t, test.wantReleaseCount, test.queryClient.releaseCount)
		})
	}
}

func TestMigrateConnFromAcceptsAuthoritativelyReconciledLongData(t *testing.T) {
	cn := metadata.CNService{ServiceID: "s1", SQLAddress: "pipe", QueryAddress: "query"}
	cluster := clusterservice.NewMOCluster(
		"",
		nil,
		0,
		clusterservice.WithDisableRefresh(),
		clusterservice.WithServices([]metadata.CNService{cn}, nil))
	defer cluster.Close()

	tun := &tunnel{}
	tun.trackClientRequest(makeStmtCommandPacket(
		frontend.COM_STMT_SEND_LONG_DATA, 41, 0, 0, 'x'))
	tun.trackClientRequest(makeSimplePacket("deallocate prepare __mo_stmt_id_41"))
	tun.trackServerResponse(makeOKPacket(8))

	cc, closeFn := createNewClientConn(t)
	defer closeFn()
	ccc := cc.(*clientConn)
	ccc.tun = tun
	ccc.queryClient = &migrationUserLockQueryClient{
		preparedStmtLongDataChecked: true,
	}
	ccc.moCluster = cluster

	_, err := ccc.migrateConnFromContext(context.Background(), "pipe")
	require.NoError(t, err)
	require.Equal(t, 1, ccc.queryClient.(*migrationUserLockQueryClient).releaseCount)
	require.True(t, tun.hasUnsafeClientState(),
		"staged-data bookkeeping remains non-cacheable until migration commits")
	tun.clearMigratedStatementState()
	require.False(t, tun.hasUnsafeClientState())
}

func (c *migrationUserLockQueryClient) NewRequest(method pb.CmdMethod) *pb.Request {
	return &pb.Request{CmdMethod: method}
}

func (c *migrationUserLockQueryClient) Release(response *pb.Response) {
	c.releaseCount++
}

func (c *migrationUserLockQueryClient) Close() error {
	return nil
}

func TestMigrateConnFromFiltersCloseThatBackendHasNotDispatched(t *testing.T) {
	cn := metadata.CNService{ServiceID: "s1", SQLAddress: "pipe", QueryAddress: "query"}
	cluster := clusterservice.NewMOCluster(
		"",
		nil,
		0,
		clusterservice.WithDisableRefresh(),
		clusterservice.WithServices([]metadata.CNService{cn}, nil))
	defer cluster.Close()

	const closedID uint32 = 41
	const liveID uint32 = 42
	tun := &tunnel{}
	commit := tun.trackClientRequest(
		makeStmtCommandPacket(frontend.COM_STMT_CLOSE, closedID))
	tun.commitClientRequest(commit)

	cc, closeFn := createNewClientConn(t)
	defer closeFn()
	ccc := cc.(*clientConn)
	ccc.tun = tun
	queryClient := &migrationUserLockQueryClient{
		userLevelLockReleaseSupported: true,
		prepareStmts: []*pb.PrepareStmt{
			{Name: frontend.GetPrepareStmtName(closedID), SQL: "select 41"},
			{Name: frontend.GetPrepareStmtName(liveID), SQL: "select 42"},
		},
	}
	ccc.queryClient = queryClient
	ccc.moCluster = cluster

	// Model the ordering where MigrateConnFrom exports the old session before
	// the backend dispatches the already-forwarded COM_STMT_CLOSE.
	resp, err := ccc.migrateConnFromContext(context.Background(), "pipe")
	assert.NoError(t, err)
	if assert.Len(t, resp.PrepareStmts, 1) {
		assert.Equal(t, frontend.GetPrepareStmtName(liveID), resp.PrepareStmts[0].Name)
	}
	assert.True(t, tun.hasUnsafeClientState(),
		"the old backend must remain non-cacheable until migration completes")

	local, remote := net.Pipe()
	defer local.Close()
	defer remote.Close()
	assert.NoError(t, ccc.migrateConnContext(
		context.Background(), "pipe", newMockServerConn(local)))
	if assert.Len(t, queryClient.migrateToPrepareStmts, 1) {
		assert.Equal(t, frontend.GetPrepareStmtName(liveID),
			queryClient.migrateToPrepareStmts[0].Name)
	}
	assert.False(t, tun.hasUnsafeClientState(),
		"successful migration carried the CLOSE into the new backend generation")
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

	err := ccc.migrateConnContext(context.Background(), "pipe", nil)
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

	err := ccc.migrateConnContext(context.Background(), "pipe", nil)
	assert.ErrorContains(t, err, "cannot migrate connection from CN without user-level lock release support")
}

func TestSetJournalByteLimit(t *testing.T) {
	for _, modes := range []bool{true, false} {
		cc := &clientConn{tun: &tunnel{}}
		for i := 0; i < 4000 && !cc.migration.journalDropped; i++ {
			var sql string
			if modes {
				sql = []string{"SET sql_mode=''", "SET sql_mode='NO_BACKSLASH_ESCAPES'"}[i%2]
			} else {
				sql = "SET @x='" + strings.Repeat("a", 8000) + "'"
			}
			trackSetForTest(t, cc, sql)
			cc.tun.trackServerResponse(makeOKPacket(8))
			require.LessOrEqual(t, cc.migration.journalBytes, maxSetJournalBytes)
		}
		require.True(t, cc.tun.journalIncomplete.Load())
		trackSetForTest(t, cc, "SET @later=1")
		cc.tun.trackServerResponse(makeOKPacket(8))
		require.Equal(t, migration{journalDropped: true}, cc.migration)
	}
}

func TestSetJournalResetAfterOverflow(t *testing.T) {
	cn := metadata.CNService{ServiceID: "s1", SQLAddress: "pipe"}
	runTestWithQueryService(t, cn, func(cc *clientConn, _ string) {
		cc.tun = &tunnel{cc: cc}
		record := func(sql string) {
			t.Helper()
			trackSetForTest(t, cc, sql)
			cc.tun.trackServerResponse(makeOKPacket(8))
		}
		largeSet := "SET @x='" + strings.Repeat("a", 8000) + "'"
		for range maxSetJournalBytes/len(largeSet) + 1 {
			record(largeSet)
		}
		require.True(t, cc.migration.journalDropped)
		require.True(t, cc.tun.journalIncomplete.Load())

		local, remote := net.Pipe()
		defer remote.Close()
		sc := &recordingMigrationServerConn{mockServerConn: newMockServerConn(local)}
		defer sc.Close()
		info := &pb.MigrateConnFromResponse{
			Principal:                 &pb.MigrateSessionPrincipal{},
			LastAffectedRows:          7,
			LastInsertIDExported:      true,
			UserDefinedVarsReplayable: true,
			SystemVariablesReplayable: true,
		}
		require.ErrorIs(t, cc.migrateConnTo(sc, info), moerr.GetOkExpectedNotSafeToStartTransfer())
		require.Empty(t, sc.statements)

		reset := makePayloadPacket(0, byte(frontend.COM_RESET_CONNECTION))
		cc.tun.trackClientRequest(reset)
		cc.tun.trackServerResponse(makeErrPacket(8))
		require.True(t, cc.migration.journalDropped)
		require.True(t, cc.tun.journalIncomplete.Load())
		cc.tun.trackClientRequest(reset)
		cc.tun.trackServerResponse(makeOKPacket(8))
		require.Equal(t, migration{}, cc.migration)
		require.False(t, cc.tun.journalIncomplete.Load())

		const zone = "SET time_zone='+00:00'"
		record(zone)
		require.Equal(t, []string{zone}, cc.migration.setVarStmts)
		require.Equal(t, []string{zone}, cc.migration.systemSetVarStmts)
		require.NoError(t, cc.migrateConnTo(sc, info))
		require.Equal(t, []string{"/* cloud_nonuser */ set transferred=1;", zone}, sc.statements)
	})
}
