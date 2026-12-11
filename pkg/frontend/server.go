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
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"io"
	"net"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/google/uuid"
	"go.uber.org/zap"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	moruntime "github.com/matrixorigin/matrixone/pkg/common/runtime"
	"github.com/matrixorigin/matrixone/pkg/common/sqlquote"
	"github.com/matrixorigin/matrixone/pkg/config"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/defines"
	"github.com/matrixorigin/matrixone/pkg/iscp"
	"github.com/matrixorigin/matrixone/pkg/logutil"
	logpb "github.com/matrixorigin/matrixone/pkg/pb/logservice"
	querypb "github.com/matrixorigin/matrixone/pkg/pb/query"
	"github.com/matrixorigin/matrixone/pkg/queryservice"
	queryclient "github.com/matrixorigin/matrixone/pkg/queryservice/client"
	"github.com/matrixorigin/matrixone/pkg/util/executor"
	v2 "github.com/matrixorigin/matrixone/pkg/util/metric/v2"
	"github.com/matrixorigin/matrixone/pkg/util/trace"
)

var (
	frontendConnectionCloseEvents = logutil.ConnectionCloseEvents{
		Expected: logutil.Event{Name: "frontend.connection.close.expected", Message: "frontend connection closed during normal lifecycle"},
		Failed:   logutil.Event{Name: "frontend.connection.close.failed", Message: "frontend connection close failed"},
	}
	frontendSessionReadEvents = logutil.ConnectionCloseEvents{
		Expected: logutil.Event{Name: "frontend.session.read.expected", Message: "frontend session read closed during normal lifecycle"},
		Failed:   logutil.Event{Name: "frontend.session.read.failed", Message: "frontend session read failed"},
	}
	frontendSessionHandleEvents = logutil.ConnectionCloseEvents{
		Expected: logutil.Event{Name: "frontend.session.handle.expected", Message: "frontend session handling closed during normal lifecycle"},
		Failed:   logutil.Event{Name: "frontend.session.handle.failed", Message: "frontend session handling failed"},
	}
)

// RelationName counter for the new connection
var initConnectionID uint32 = 1000

// ConnIDAllocKey is used get connection ID from HAKeeper.
var ConnIDAllocKey = "____server_conn_id"

const (
	// The request handler owns the connection read loop while a statement is
	// executing, so probe every active request from the first monitor tick.
	clientDisconnectProbeInterval = time.Second
	clientDisconnectProbeGrace    = 0
)

// MOServer MatrixOne Server
type MOServer struct {
	addr         string
	uaddr        string
	rm           *RoutineManager
	handler      func(*Conn, []byte) error
	mu           sync.RWMutex
	wg           sync.WaitGroup
	running      bool
	stopping     bool
	stopOnce     sync.Once
	stopErr      error
	connections  map[net.Conn]struct{}
	connectionWG sync.WaitGroup

	pu        *config.ParameterUnit
	listeners []net.Listener
	service   string
}

// Server interface is for mock MOServer
type Server interface {
	GetRoutineManager() *RoutineManager
	Start() error
	Stop() error
}

// BaseService is an interface which indicates that the instance is
// the base CN service and should implement the following methods.
type BaseService interface {
	// ID returns the ID of the service.
	ID() string
	// SQLAddress returns the SQL listen address of the service.
	SQLAddress() string
	// SessionMgr returns the session manager instance of the service.
	SessionMgr() *queryservice.SessionManager
	// CheckTenantUpgrade used to upgrade tenant metadata if the tenant is old version.
	CheckTenantUpgrade(ctx context.Context, tenantID int64) error
	// GetFinalVersion Get mo final version, which is based on the current code
	GetFinalVersion() string
	// UpgradeTenant used to upgrade tenant
	UpgradeTenant(ctx context.Context, tenantName string, retryCount uint32, isALLAccount bool) error
}

func (mo *MOServer) GetRoutineManager() *RoutineManager {
	return mo.rm
}

func (mo *MOServer) Start() error {
	mo.mu.Lock()
	defer mo.mu.Unlock()
	if mo.stopping {
		return moerr.NewInvalidStateNoCtx("frontend server is stopped")
	}
	address := mo.addr
	if len(mo.listeners) > 0 && mo.listeners[0] != nil {
		address = mo.listeners[0].Addr().String()
	}
	logutil.Infof("Server Listening on : %s ", address)
	mo.running = true
	mo.startTempTableGC(24 * time.Hour)
	mo.startConnectionLivenessMonitor()
	mo.startListener()
	setMoServerStarted(mo.service, true)
	return nil
}

func (mo *MOServer) startConnectionLivenessMonitor() {
	if mo == nil || mo.rm == nil || mo.rm.ctx == nil {
		return
	}
	mo.wg.Add(1)
	go func() {
		defer mo.wg.Done()
		ticker := time.NewTicker(clientDisconnectProbeInterval)
		defer ticker.Stop()
		for {
			select {
			case <-mo.rm.ctx.Done():
				return
			case now := <-ticker.C:
				mo.rm.cancelDisconnectedRequests(now, clientDisconnectProbeGrace, connectionPeerClosed)
			}
		}
	}()
}

func (mo *MOServer) Stop() error {
	mo.stopOnce.Do(func() { mo.stopErr = mo.stop() })
	return mo.stopErr
}

func (mo *MOServer) stop() error {
	mo.mu.Lock()
	mo.stopping = true
	mo.running = false
	listeners := mo.listeners
	mo.listeners = nil
	mo.mu.Unlock()

	var err error
	for _, listener := range listeners {
		err = errors.Join(err, listener.Close())
	}

	logutil.Debug("application listener closed")

	// Cancel context first to allow goroutines (like startTempTableGC) to exit,
	// then wait for them to complete. This prevents deadlock where wg.Wait()
	// blocks while goroutines wait for ctx.Done().
	if mo.rm != nil {
		mo.rm.cancelCtx()
	}
	mo.wg.Wait()

	// Include connections still allocating a session or handshaking, which are
	// not necessarily registered in RoutineManager yet. Admission is sealed;
	// never hold mu while interrupting I/O or joining deferred session cleanup.
	mo.mu.Lock()
	connections := make([]net.Conn, 0, len(mo.connections))
	for conn := range mo.connections {
		connections = append(connections, conn)
	}
	mo.mu.Unlock()
	for _, conn := range connections {
		_ = conn.Close()
	}
	if mo.rm != nil {
		mo.rm.killNetConns()
	}
	mo.connectionWG.Wait()

	logutil.Debug("application stopped")
	return err
}

func (mo *MOServer) IsRunning() bool {
	mo.mu.RLock()
	defer mo.mu.RUnlock()
	return mo.running
}

func (mo *MOServer) startListener() {
	logutil.Debug("mo server accept loop started")
	defer func() {
		logutil.Debug("mo server accept loop stopped")
	}()

	for _, listener := range mo.listeners {
		mo.wg.Add(1)
		go mo.startAccept(mo.rm.ctx, listener)
	}
}

func (mo *MOServer) startAccept(ctx context.Context, listener net.Listener) {
	defer mo.wg.Done()

	var tempDelay time.Duration
	quit := false
	for {
		select {
		case <-ctx.Done():
			quit = true
		default:

		}
		if quit {
			break
		}
		conn, err := listener.Accept()
		if err != nil {

			if ne, ok := err.(net.Error); ok && ne.Timeout() {
				if tempDelay == 0 {
					tempDelay = 5 * time.Millisecond
				} else {
					tempDelay *= 2
				}
				if max := 1 * time.Second; tempDelay > max {
					tempDelay = max
				}
				time.Sleep(tempDelay)
				continue
			}
			return
		}
		tempDelay = 0

		if !mo.admitConnection(conn) {
			_ = conn.Close()
			return
		}
		go func() {
			defer mo.releaseConnection(conn)
			mo.handleConn(ctx, conn)
		}()
	}
}

func (mo *MOServer) admitConnection(conn net.Conn) bool {
	mo.mu.Lock()
	defer mo.mu.Unlock()
	if mo.stopping {
		return false
	}
	if mo.connections == nil {
		mo.connections = make(map[net.Conn]struct{})
	}
	mo.connections[conn] = struct{}{}
	mo.connectionWG.Add(1)
	return true
}

func (mo *MOServer) releaseConnection(conn net.Conn) {
	// Also close connections whose session allocation failed before rs existed.
	_ = conn.Close()
	mo.mu.Lock()
	delete(mo.connections, conn)
	mo.mu.Unlock()
	mo.connectionWG.Done()
}

// RunTempTableGC runs one cleanup round for a local CN using its frontend lifetime.
func RunTempTableGC(service string) error {
	vars := getServerLevelVars(service)
	if vars == nil {
		return moerr.NewInvalidStateNoCtx("temporary table GC frontend is not initialized")
	}
	rm, _ := vars.RtMgr.Load().(*RoutineManager)
	if rm == nil {
		return moerr.NewInvalidStateNoCtx("temporary table GC frontend is not initialized")
	}
	return rm.cleanOrphanTempTables()
}

func (rm *RoutineManager) cleanOrphanTempTables() error {
	if rm.ctx == nil || rm.sessionManager == nil || rm.pu == nil ||
		rm.pu.StorageEngine == nil || rm.pu.TxnClient == nil {
		return nil
	}

	ctx, cancel := context.WithTimeoutCause(rm.ctx, 60*time.Second, context.DeadlineExceeded)
	defer cancel()
	ctx = defines.AttachTemporaryTableAccess(ctx)

	rt := moruntime.ServiceRuntime(rm.service)
	if rt == nil {
		return nil
	}
	if _, ok := rt.GetGlobalVariables(moruntime.InternalSQLExecutor); !ok {
		logutil.Warn("temp-table-cleanup: internal sql executor not ready")
		return nil
	}

	candidates, err := queryTempTables(ctx, rm.service)
	if err != nil || len(candidates) == 0 {
		return err
	}

	// Only consider tables already visible before taking the session inventories.
	// Remove live owners from the candidate set, and use the remainder only after
	// every possible owner CN has supplied a complete inventory.
	unowned := make(map[uuid.UUID]struct{}, len(candidates))
	for _, tbl := range candidates {
		unowned[tbl.owner] = struct{}{}
	}
	if err := rm.excludeLiveTempTableOwners(ctx, unowned); err != nil {
		return err
	}

	for _, tbl := range candidates {
		if err := ctx.Err(); err != nil {
			return err
		}
		if _, ok := unowned[tbl.owner]; !ok {
			continue
		}
		dropSQL := "drop table if exists " + sqlquote.QualifiedIdent(tbl.db, tbl.name)
		res, err := iscp.ExecWithResult(ctx, dropSQL, rm.service, nil)
		if err != nil {
			logutil.Warnf("temp-table-cleanup: drop %s.%s failed: %v", tbl.db, tbl.name, err)
			continue
		}
		res.Close()
	}
	return ctx.Err()
}

func (rm *RoutineManager) excludeLiveTempTableOwners(ctx context.Context, unowned map[uuid.UUID]struct{}) error {
	keeper := rm.pu.HAKeeperClient
	if keeper == nil {
		return moerr.NewInvalidStateNoCtx("temporary table GC requires HAKeeper")
	}
	state, err := keeper.GetClusterState(ctx)
	if err != nil {
		return errors.Join(err, moerr.NewInternalError(ctx, "temporary table GC: read HAKeeper registrations"))
	}
	// Routing and ClusterDetails can hide registered CNs that still have SQL
	// sessions. Use the raw registrations and supplement them with deletions.
	stores := state.CNState.Stores
	if _, ok := stores[rm.service]; !ok {
		return moerr.NewInvalidStatef(ctx, "temporary table GC: local CN %q is missing from HAKeeper", rm.service)
	}
	endpoints := make(map[string]string, len(stores))
	for id, store := range stores {
		if id == "" || store.QueryAddress == "" {
			return moerr.NewInvalidStatef(ctx, "temporary table GC: incomplete registration for CN %q", id)
		}
		if other, exists := endpoints[store.QueryAddress]; exists {
			return moerr.NewInvalidStatef(ctx, "temporary table GC: CNs %q and %q share a query address", other, id)
		}
		endpoints[store.QueryAddress] = id
	}

	details, err := keeper.GetClusterDetails(ctx)
	if err != nil {
		return errors.Join(err, moerr.NewInternalError(ctx, "temporary table GC: read HAKeeper cluster details"))
	}
	if details.CNDeletionSessionsUnresolved {
		return moerr.NewInvalidState(ctx, "temporary table GC: departed CN sessions are unresolved")
	}
	// ClusterDetails preserves the HAKeeper Raft application order. Walk it
	// backward so a drain can cover earlier Tracked deletions of the same CN instance.
	type cnInstance struct {
		id         string
		generation uint64
	}
	drained := make(map[cnInstance]struct{})
	for i := len(details.DeletedStores) - 1; i >= 0; i-- {
		deleted := details.DeletedStores[i]
		if deleted.StoreType != "CN" {
			continue
		}
		registered, live := stores[deleted.UUID]
		evidence := deleted.CNDeletionSessionEvidence
		if evidence == nil {
			// Legacy tombstones only identify the registration by UUID.
			if !live {
				return moerr.NewInvalidStatef(ctx, "temporary table GC: deleted CN %q has not re-registered", deleted.UUID)
			}
			continue
		}
		if deleted.UUID != "" && evidence.Generation != 0 {
			instance := cnInstance{id: deleted.UUID, generation: evidence.Generation}
			if evidence.State == logpb.CNSQLSessionDrained {
				drained[instance] = struct{}{}
				continue
			}
			if evidence.State == logpb.CNSQLSessionTracked {
				if _, covered := drained[instance]; covered ||
					(live && registered.ViewMetadataAdmissionGeneration == evidence.Generation) {
					continue
				}
			}
		}
		return moerr.NewInvalidStatef(ctx, "temporary table GC: deleted CN %q lacks complete SQL session evidence", deleted.UUID)
	}
	visible := make(map[string]struct{}, len(details.CNStores))
	for _, store := range details.CNStores {
		registered, ok := stores[store.UUID]
		if _, duplicate := visible[store.UUID]; duplicate || !ok ||
			registered.QueryAddress != store.QueryAddress || registered.UpTime != store.UpTime ||
			registered.ViewMetadataAdmissionGeneration != store.ViewMetadataAdmissionGeneration {
			return moerr.NewInvalidStatef(ctx, "temporary table GC: inconsistent registration for CN %q", store.UUID)
		}
		visible[store.UUID] = struct{}{}
	}
	for id, store := range stores {
		if _, ok := visible[id]; !ok &&
			!(details.ViewMetadataAdmission != nil && !store.ViewMetadataAdmissionReady &&
				store.ViewMetadataAdmissionGeneration == 0) {
			return moerr.NewInvalidStatef(ctx, "temporary table GC: CN %q is missing from cluster details", id)
		}
	}

	for _, session := range rm.sessionManager.GetAllSessions() {
		id, err := uuid.Parse(session.GetUUIDString())
		if err != nil || id == uuid.Nil {
			return moerr.NewInvalidStateNoCtx("temporary table GC: invalid local session ID")
		}
		delete(unowned, id)
	}
	for id, store := range stores {
		if id == rm.service {
			continue
		}
		if err := excludePeerTempTableOwners(ctx, rm.pu.QueryClient, id, store.QueryAddress, unowned); err != nil {
			return err
		}
	}
	return ctx.Err()
}

func excludePeerTempTableOwners(
	ctx context.Context,
	qc queryclient.QueryClient,
	cnID, address string,
	unowned map[uuid.UUID]struct{},
) error {
	if qc == nil {
		return moerr.NewInvalidStateNoCtx("temporary table GC requires the CN query client")
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	req := qc.NewRequest(querypb.CmdMethod_ShowProcessList)
	req.ShowProcessListRequest = &querypb.ShowProcessListRequest{SysTenant: true}
	resp, err := qc.SendMessage(ctx, address, req)
	if resp != nil {
		defer qc.Release(resp)
	}
	if err != nil {
		return errors.Join(err, moerr.NewInternalErrorf(ctx, "temporary table GC: read sessions on CN %q", cnID))
	}
	if resp == nil || resp.CmdMethod != querypb.CmdMethod_ShowProcessList || resp.ShowProcessListResponse == nil {
		return moerr.NewInvalidStatef(ctx, "temporary table GC: incomplete session inventory from CN %q", cnID)
	}
	for _, session := range resp.ShowProcessListResponse.Sessions {
		if session == nil || (session.NodeID != "" && session.NodeID != cnID) {
			return moerr.NewInvalidStatef(ctx, "temporary table GC: invalid session inventory from CN %q", cnID)
		}
		id, err := uuid.Parse(session.SessionID)
		if err != nil || id == uuid.Nil {
			return moerr.NewInvalidStatef(ctx, "temporary table GC: invalid session ID from CN %q", cnID)
		}
		delete(unowned, id)
	}
	return nil
}

type tempTableEntry struct {
	db    string
	name  string
	owner uuid.UUID
}

func queryTempTables(ctx context.Context, service string) ([]tempTableEntry, error) {
	sql := "select reldatabase, relname from mo_catalog.mo_tables where relkind = 'temporary_table'"
	res, err := iscp.ExecWithResult(ctx, sql, service, nil)
	if err != nil {
		return nil, err
	}
	defer res.Close()

	var entries []tempTableEntry
	res.ReadRows(func(rows int, cols []*vector.Vector) bool {
		dbs := executor.GetStringRows(cols[0])
		names := executor.GetStringRows(cols[1])
		for i, db := range dbs {
			name := names[i]
			physical, temporary := strings.CutPrefix(name, defines.TempTableNamePrefix)
			owner, _, hasSuffix := strings.Cut(physical, "_")
			if db == "" || !temporary || !hasSuffix || len(owner) != 32 {
				continue
			}
			id, err := uuid.Parse(owner)
			if err != nil || id == uuid.Nil {
				continue
			}
			entries = append(entries, tempTableEntry{db: db, name: name, owner: id})
		}
		return true
	})
	return entries, nil
}

func (mo *MOServer) startTempTableGC(interval time.Duration) {
	if mo == nil || mo.rm == nil || mo.rm.ctx == nil {
		logutil.Infof("temp table gc not started")
		return
	}
	logutil.Infof("temp table gc started")
	ctx := mo.rm.ctx
	ticker := time.NewTicker(interval)
	mo.wg.Add(1)
	go func() {
		defer mo.wg.Done()
		for {
			select {
			case <-ctx.Done():
				ticker.Stop()
				return
			case <-ticker.C:
				_, _ = ExecuteFuncWithRecover(func() error {
					if err := mo.rm.cleanOrphanTempTables(); err != nil {
						logutil.Warnf("temp table gc failed: %v", err)
					}
					return nil
				})
			}
		}
	}()
}

func (mo *MOServer) handleConn(ctx context.Context, conn net.Conn) {
	var rs *Conn
	var err error
	defer func() {
		if rs != nil {
			if err := rs.Close(); err != nil {
				logutil.LogConnectionCloseEvent(frontendConnectionCloseEvents, err)
			}
		}
	}()

	rs, err = NewIOSession(conn, mo.pu, mo.service)
	if err != nil {
		logutil.Error("NewIOSession error", zap.Error(err))
		return
	}
	err = mo.rm.Created(rs)
	if err != nil {
		logutil.Error("Create routine error", zap.Error(err))
		return
	}
	err = mo.handshake(rs)
	if err != nil {
		logutil.Error("HandShake error", zap.Error(err))
		return
	}
	mo.handleLoop(ctx, rs)
}

func (mo *MOServer) handleLoop(ctx context.Context, rs *Conn) {
	if err := mo.handleMessage(ctx, rs); err != nil {
		logutil.LogConnectionCloseEvent(frontendSessionHandleEvents, err)
	}
}

func (mo *MOServer) handshake(rs *Conn) error {
	var err error
	var isTlsHeader bool
	rm := mo.rm
	ctx, span := trace.Start(rm.getCtx(), "RoutineManager.Handler",
		trace.WithKind(trace.SpanKindStatement))
	defer span.End()

	//set connect timeout
	tempCtx, tempCancel := context.WithTimeoutCause(ctx, getPu(mo.service).SV.ConnectTimeout.Duration, moerr.CauseHandshake)
	defer tempCancel()

	routine := rm.getRoutine(rs)
	if routine == nil {
		logutil.Error(
			"Failed to handshake with server, routine does not exist...",
			zap.Error(err))
		return err
	}

	protocol := routine.getProtocol()

	ses := routine.getSession()
	ts := ses.timestampMap

	ts[TSEstablishStart] = time.Now()
	ses.Debugf(tempCtx, "HANDLE HANDSHAKE")

	err = protocol.WriteHandshake()

	if err != nil {
		logutil.Error(
			"Failed to handshake with server, quitting routine...",
			zap.Error(err))
		routine.killConnection(true)
		return err
	}

	ses.Debugf(rm.getCtx(), "have sent handshake packet to connection %s", rs.RemoteAddress())

	for !protocol.GetBool(ESTABLISHED) {
		var payload []byte
		payload, err = rs.Read()
		if err != nil {
			return err
		}

		if protocol.GetU32(CAPABILITY)&CLIENT_SSL != 0 && !protocol.GetBool(TLS_ESTABLISHED) {
			ses.Debugf(tempCtx, "setup ssl")
			isTlsHeader, err = protocol.HandleHandshake(tempCtx, payload)
			if err != nil {
				err = moerr.AttachCause(tempCtx, err)
				ses.Error(tempCtx,
					"An error occurred",
					zap.Error(err))
				return err
			}
			if isTlsHeader {
				ts[TSUpgradeTLSStart] = time.Now()
				ses.Debugf(tempCtx, "upgrade to TLS")
				// do upgradeTls
				tlsConn := tls.Server(rs.connForTLS(), rm.getTlsConfig())
				ses.Debugf(tempCtx, "get TLS conn ok")
				tlsCtx, cancelFun := context.WithTimeoutCause(tempCtx, 20*time.Second, moerr.CauseHandshake2)
				if err = tlsConn.HandshakeContext(tlsCtx); err != nil {
					err = moerr.AttachCause(tlsCtx, err)
					ses.Error(tempCtx,
						"Error occurred before cancel()",
						zap.Error(err))
					cancelFun()
					ses.Error(tempCtx,
						"Error occurred after cancel()",
						zap.Error(err))
					return err
				}
				cancelFun()
				ses.Debugf(tempCtx, "TLS handshake ok")
				rs.UseConn(tlsConn)
				ses.Debugf(tempCtx, "TLS handshake finished")

				// tls upgradeOk
				protocol.SetBool(TLS_ESTABLISHED, true)
				ts[TSUpgradeTLSEnd] = time.Now()
				v2.UpgradeTLSDurationHistogram.Observe(ts[TSUpgradeTLSEnd].Sub(ts[TSUpgradeTLSStart]).Seconds())
			} else {
				// client don't ask server to upgrade TLS
				if err := protocol.Authenticate(tempCtx); err != nil {
					return moerr.AttachCause(tempCtx, err)
				}
				mo.applyInteractiveWaitTimeout(tempCtx, ses, protocol)
				protocol.SetBool(TLS_ESTABLISHED, true)
				protocol.SetBool(ESTABLISHED, true)
			}
		} else {
			ses.Debugf(tempCtx, "handleHandshake")
			isTlsHeader, err = protocol.HandleHandshake(tempCtx, payload)
			if err != nil {
				err = moerr.AttachCause(tempCtx, err)
				ses.Error(tempCtx,
					"Error occurred",
					zap.Error(err))
				return err
			}
			if isTlsHeader {
				ts[TSUpgradeTLSStart] = time.Now()
				ses.Debugf(tempCtx, "upgrade to TLS")
				// do upgradeTls
				tlsConn := tls.Server(rs.connForTLS(), rm.getTlsConfig())
				ses.Debugf(tempCtx, "get TLS conn ok")
				tlsCtx, cancelFun := context.WithTimeoutCause(tempCtx, 20*time.Second, moerr.CauseHandshake2)
				if err = tlsConn.HandshakeContext(tlsCtx); err != nil {
					err = moerr.AttachCause(tlsCtx, err)
					ses.Error(tempCtx,
						"Error occurred before cancel()",
						zap.Error(err))
					cancelFun()
					ses.Error(tempCtx,
						"Error occurred after cancel()",
						zap.Error(err))
					return err
				}
				cancelFun()
				ses.Debugf(tempCtx, "TLS handshake ok")
				rs.UseConn(tlsConn)
				ses.Debugf(tempCtx, "TLS handshake finished")

				// tls upgradeOk
				protocol.SetBool(TLS_ESTABLISHED, true)
				ts[TSUpgradeTLSEnd] = time.Now()
				v2.UpgradeTLSDurationHistogram.Observe(ts[TSUpgradeTLSEnd].Sub(ts[TSUpgradeTLSStart]).Seconds())
			} else {
				if err = protocol.Authenticate(tempCtx); err != nil {
					return moerr.AttachCause(tempCtx, err)
				}
				mo.applyInteractiveWaitTimeout(tempCtx, ses, protocol)
				protocol.SetBool(ESTABLISHED, true)
			}
		}
		ts[TSEstablishEnd] = time.Now()
		v2.EstablishDurationHistogram.Observe(ts[TSEstablishEnd].Sub(ts[TSEstablishStart]).Seconds())
		ses.Info(ctx, fmt.Sprintf("mo accept connection, time cost of Created: %s, Establish: %s, UpgradeTLS: %s, Authenticate: %s, SendErrPacket: %s, SendOKPacket: %s, CheckTenant: %s, CheckUser: %s, CheckRole: %s, CheckDbName: %s, InitGlobalSysVar: %s",
			ts[TSCreatedEnd].Sub(ts[TSCreatedStart]).String(),
			ts[TSEstablishEnd].Sub(ts[TSEstablishStart]).String(),
			ts[TSUpgradeTLSEnd].Sub(ts[TSUpgradeTLSStart]).String(),
			ts[TSAuthenticateEnd].Sub(ts[TSAuthenticateStart]).String(),
			ts[TSSendErrPacketEnd].Sub(ts[TSSendErrPacketStart]).String(),
			ts[TSSendOKPacketEnd].Sub(ts[TSSendOKPacketStart]).String(),
			ts[TSCheckTenantEnd].Sub(ts[TSCheckTenantStart]).String(),
			ts[TSCheckUserEnd].Sub(ts[TSCheckUserStart]).String(),
			ts[TSCheckRoleEnd].Sub(ts[TSCheckRoleStart]).String(),
			ts[TSCheckDbNameEnd].Sub(ts[TSCheckDbNameStart]).String(),
			ts[TSInitGlobalSysVarEnd].Sub(ts[TSInitGlobalSysVarStart]).String()))

		dbName := protocol.GetStr(DBNAME)
		if dbName != "" {
			ses.SetDatabaseName(dbName)
		}
		rm.sessionManager.AddSession(ses)
	}

	return nil
}

func nextConnectionID() uint32 {
	return atomic.AddUint32(&initConnectionID, 1)
}

var serverVarsMap sync.Map

const (
	optimizerStatsPublisherStripes = 64
	optimizerStatsVersionEntries   = 64 * 1024
)

type optimizerStatsTableKey struct {
	accountID uint32
	tableID   uint64
}

func init() {
	InitServerLevelVars("")
}

func getServerLevelVars(service string) *ServerLevelVariables {
	//always there
	ret, _ := serverVarsMap.Load(service)
	if ret == nil {
		return nil
	}
	return ret.(*ServerLevelVariables)
}

func InitServerLevelVars(service string) {
	vars := &ServerLevelVariables{
		optimizerStatsVersions: make(map[optimizerStatsTableKey]uint64),
	}
	for i := range vars.optimizerStatsPublish {
		vars.optimizerStatsPublish[i] = make(chan struct{}, 1)
	}
	serverVarsMap.LoadOrStore(service, vars)
	getServerLevelVars(service)
}

func getOptimizerStatsVars(service string) *ServerLevelVariables {
	vars := getServerLevelVars(service)
	if vars == nil {
		InitServerLevelVars(service)
		vars = getServerLevelVars(service)
	}
	return vars
}

func getSessionAlloc(service string) Allocator {
	return getServerLevelVars(service).sessionAlloc.Load().(Allocator)
}

func setSessionAlloc(service string, s Allocator) {
	getServerLevelVars(service).sessionAlloc.Store(s)
}

func SetSessionAlloc(service string, s Allocator) {
	setSessionAlloc(service, s)
}

func setRtMgr(service string, rtMgr *RoutineManager) {
	getServerLevelVars(service).RtMgr.Store(rtMgr)
}

func getRtMgr(service string) *RoutineManager {
	v := getServerLevelVars(service).RtMgr.Load()
	if v != nil {
		return v.(*RoutineManager)
	}
	return nil
}

func setPu(service string, pu *config.ParameterUnit) {
	getServerLevelVars(service).Pu.Store(pu)
}

func publishPuIfAbsent(service string, pu *config.ParameterUnit) *config.ParameterUnit {
	InitServerLevelVars(service)
	vars := getServerLevelVars(service)
	if vars.Pu.CompareAndSwap(nil, pu) {
		return pu
	}
	return vars.Pu.Load().(*config.ParameterUnit)
}

func SetPUForExternalUT(service string, pu *config.ParameterUnit) {
	setPu(service, pu)
}

func getPuIfPresent(service string) *config.ParameterUnit {
	vars := getServerLevelVars(service)
	if vars == nil {
		return nil
	}
	value := vars.Pu.Load()
	if value == nil {
		return nil
	}
	pu, _ := value.(*config.ParameterUnit)
	return pu
}

func getPu(service string) *config.ParameterUnit {
	pu := getPuIfPresent(service)
	if pu == nil {
		panic("parameter unit is not initialized")
	}
	return pu
}

func currentOptimizerStatsClock(service string) uint64 {
	vars := getOptimizerStatsVars(service)
	vars.optimizerStatsMu.RLock()
	defer vars.optimizerStatsMu.RUnlock()
	return vars.optimizerStatsClock
}

func currentOptimizerStatsVersion(service string, key optimizerStatsTableKey) uint64 {
	vars := getOptimizerStatsVars(service)
	vars.optimizerStatsMu.RLock()
	defer vars.optimizerStatsMu.RUnlock()
	return currentOptimizerStatsVersionLocked(vars, key)
}

func advanceOptimizerStatsVersion(service string, key optimizerStatsTableKey) uint64 {
	vars := getOptimizerStatsVars(service)
	vars.optimizerStatsMu.Lock()
	defer vars.optimizerStatsMu.Unlock()
	return advanceOptimizerStatsVersionLocked(vars, key, optimizerStatsVersionEntries)
}

func currentOptimizerStatsVersionLocked(vars *ServerLevelVariables, key optimizerStatsTableKey) uint64 {
	if version, ok := vars.optimizerStatsVersions[key]; ok {
		return version
	}
	return vars.optimizerStatsReset
}

func advanceOptimizerStatsVersionLocked(
	vars *ServerLevelVariables,
	key optimizerStatsTableKey,
	maxEntries int,
) uint64 {
	if _, exists := vars.optimizerStatsVersions[key]; !exists && len(vars.optimizerStatsVersions) >= maxEntries {
		// Explicit ANALYZE of many short-lived tables must not grow process
		// metadata forever. A rare compaction advances the missing-key token,
		// making every older cache label conservatively stale before reuse.
		vars.optimizerStatsClock++
		vars.optimizerStatsReset = vars.optimizerStatsClock
		clear(vars.optimizerStatsVersions)
	}
	vars.optimizerStatsClock++
	vars.optimizerStatsVersions[key] = vars.optimizerStatsClock
	return vars.optimizerStatsClock
}

func optimizerStatsVersionsCurrent(
	service string,
	versions map[optimizerStatsTableKey]uint64,
) bool {
	if len(versions) == 0 {
		return true
	}
	vars := getOptimizerStatsVars(service)
	vars.optimizerStatsMu.RLock()
	defer vars.optimizerStatsMu.RUnlock()
	for key, version := range versions {
		if currentOptimizerStatsVersionLocked(vars, key) != version {
			return false
		}
	}
	return true
}

func optimizerStatsPublisherStripe(key optimizerStatsTableKey) int {
	mixed := key.tableID ^ uint64(key.accountID)*0x9e3779b97f4a7c15
	return int(mixed % optimizerStatsPublisherStripes)
}

func acquireOptimizerStatsPublisher(
	ctx context.Context,
	service string,
	key optimizerStatsTableKey,
) (func(), error) {
	admission := getOptimizerStatsVars(service).optimizerStatsPublish[optimizerStatsPublisherStripe(key)]
	select {
	case admission <- struct{}{}:
		return func() { <-admission }, nil
	case <-ctx.Done():
		return nil, context.Cause(ctx)
	}
}

func setAicm(service string, aicm *defines.AutoIncrCacheManager) {
	getServerLevelVars(service).Aicm.Store(aicm)
}

func getAicm(service string) *defines.AutoIncrCacheManager {
	ret := getServerLevelVars(service).Aicm
	if ret.Load() != nil {
		return ret.Load().(*defines.AutoIncrCacheManager)
	}
	return nil
}

func MoServerIsStarted(service string) bool {
	vars := getServerLevelVars(service)
	if vars == nil {
		return false
	}
	return vars.moServerStarted.Load()
}

func setMoServerStarted(service string, b bool) {
	getServerLevelVars(service).moServerStarted.Store(b)
}

func NewMOServer(
	ctx context.Context,
	addr string,
	pu *config.ParameterUnit,
	aicm *defines.AutoIncrCacheManager,
	baseService BaseService,
) *MOServer {
	service := ""
	if baseService != nil {
		service = baseService.ID()
	}
	InitServerLevelVars(service)
	setPu(service, pu)
	setAicm(service, aicm)
	setSessionAlloc(service, NewSessionAllocator(pu))
	rm, err := NewRoutineManager(ctx, service)
	if err != nil {
		logutil.Panicf("start server failed with %+v", err)
	}
	mo := &MOServer{
		addr:    addr,
		uaddr:   pu.SV.UnixSocketAddress,
		rm:      rm,
		pu:      pu,
		handler: rm.Handler,
		service: service,
	}
	constructed := false
	defer func() {
		if !constructed {
			if err := mo.Stop(); err != nil {
				logutil.Errorf("failed to stop partially constructed frontend: %v", err)
			}
		}
	}()
	setRtMgr(service, rm)
	rm.setBaseService(baseService)
	if baseService != nil {
		rm.setSessionMgr(baseService.SessionMgr())
	}
	// TODO asyncFlushBatch
	unixAddr := pu.SV.GetUnixSocketAddress()
	listenerTcp, err := net.Listen("tcp", addr)
	if err != nil {
		logutil.Panicf("start server failed with %+v", err)
	}
	mo.listeners = append(mo.listeners, listenerTcp)
	if unixAddr != "" {
		listenerUnix, err := net.Listen("unix", unixAddr)
		if err != nil {
			logutil.Panicf("start server failed with %+v", err)
		}
		mo.listeners = append(mo.listeners, listenerUnix)
	}
	constructed = true
	return mo
}

// handleMessage receives the message from the client and executes it
func (mo *MOServer) handleMessage(ctx context.Context, rs *Conn) error {
	quit := false
	for {
		select {
		case <-ctx.Done():
			quit = true
		default:
		}
		if quit {
			break
		}
		err := mo.handleRequest(rs)
		if err != nil {
			if err == io.EOF {
				return nil
			}

			logutil.LogConnectionCloseEvent(frontendSessionReadEvents, err)
			return err
		}
	}
	return nil
}

func (mo *MOServer) handleRequest(rs *Conn) error {
	var msg []byte
	var err error
	if !mo.IsRunning() {
		return io.EOF
	}

	mo.applyIdleTimeout(rs)
	msg, err = rs.Read()
	if err != nil {
		if err == io.EOF {
			return err
		}

		logutil.LogConnectionCloseEvent(frontendSessionReadEvents, err)
		return err
	}

	err = mo.rm.Handler(rs, msg)
	if err != nil {
		if err == io.EOF || skipClientQuit(err.Error()) {
			// COM_QUIT is terminal on the wire: the client has finished the
			// session and waits for the server to close the connection, so
			// the read loop must not keep waiting for a next command. A killed
			// request can also hand off a clean EOF after its response. Both
			// paths let handleConn own connection and session cleanup.
			return io.EOF
		}
		logutil.LogConnectionCloseEvent(frontendSessionHandleEvents, err)
		return err
	}
	return nil
}

func (mo *MOServer) applyIdleTimeout(rs *Conn) {
	rm := mo.rm
	if rm == nil {
		return
	}
	routine := rm.getRoutine(rs)
	if routine == nil {
		return
	}
	ses := routine.getSession()
	if ses == nil {
		return
	}
	val, err := ses.GetSessionSysVar("wait_timeout")
	if err != nil {
		return
	}
	timeoutSec, ok := val.(int64)
	if !ok {
		return
	}
	if timeoutSec <= 0 {
		rs.SetTimeout(0)
		return
	}
	rs.SetTimeout(time.Duration(timeoutSec) * time.Second)
}

func (mo *MOServer) applyInteractiveWaitTimeout(ctx context.Context, ses *Session, protocol MysqlRrWr) {
	if protocol.GetU32(CAPABILITY)&CLIENT_INTERACTIVE == 0 {
		return
	}
	val, err := ses.GetSessionSysVar("interactive_timeout")
	if err != nil {
		return
	}
	if err = ses.SetSessionSysVar(ctx, "wait_timeout", val); err != nil {
		ses.Errorf(ctx, "set wait_timeout from interactive_timeout failed: %v", err)
		return
	}
	// The interactive handshake deterministically reproduces this assignment
	// on the target, so it must not make legacy replay fail closed.
	ses.markMigrationSystemVarReplayable("wait_timeout", true)
}
