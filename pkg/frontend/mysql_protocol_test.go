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
	"bytes"
	"context"
	"database/sql"
	"encoding/binary"
	"encoding/hex"
	"fmt"
	"io"
	"math"
	"net"
	"reflect"
	"strconv"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/BurntSushi/toml"
	mysqlDriver "github.com/go-sql-driver/mysql"
	"github.com/golang/mock/gomock"
	fuzz "github.com/google/gofuzz"
	"github.com/prashantv/gostub"
	"github.com/smartystreets/goconvey/convey"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/zap"
	"go.uber.org/zap/zapcore"
	"go.uber.org/zap/zaptest/observer"

	molog "github.com/matrixorigin/matrixone/pkg/common/log"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/config"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/bytejson"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/defines"
	mock_frontend "github.com/matrixorigin/matrixone/pkg/frontend/test"
	"github.com/matrixorigin/matrixone/pkg/logutil"
	"github.com/matrixorigin/matrixone/pkg/pb/metadata"
	planPb "github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/pb/proxy"
	"github.com/matrixorigin/matrixone/pkg/pb/txn"
	"github.com/matrixorigin/matrixone/pkg/perfcounter"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect/mysql"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	"github.com/matrixorigin/matrixone/pkg/sql/plan"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/matrixorigin/matrixone/pkg/txn/client"
	"github.com/matrixorigin/matrixone/pkg/vm/engine"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
)

func newObservedProtocolSession() (*Session, *observer.ObservedLogs) {
	core, logs := observer.New(zapcore.DebugLevel)
	ses := &Session{
		logger:   molog.GetServiceLogger(zap.New(core), metadata.ServiceType_CN, "test"),
		logLevel: zapcore.DebugLevel,
	}
	ses.loggerOnce.Do(func() {})
	return ses, logs
}

func TestMysqlProtocolReceiveExtraInfoFragmentedGreeting(t *testing.T) {
	client, server := net.Pipe()
	defer client.Close()
	defer server.Close()
	info := proxy.ExtraInfo{ConnectionID: 99, Salt: []byte("12345678901234567890")}
	wire, err := info.Encode()
	require.NoError(t, err)
	require.NoError(t, client.SetWriteDeadline(time.Now().Add(3*time.Second)))
	done := make(chan error, 1)
	go func() {
		_, err := client.Write(wire[:1])
		if err == nil {
			time.Sleep(defaultSaltReadTimeout + 50*time.Millisecond)
			_, err = client.Write(wire[1:])
		}
		done <- err
	}()
	conn := &Conn{conn: server}
	ses, _ := newObservedProtocolSession()
	proto := &MysqlProtocolImpl{
		ctx: context.Background(), ses: ses, tcpConn: conn, connectionID: 42,
		io: gIO, SV: &config.FrontendParameters{},
	}
	require.NoError(t, proto.receiveExtraInfo(conn))
	require.Equal(t, info.ConnectionID, proto.connectionID)
	require.NoError(t, <-done)
	require.True(t, ses.fromProxy)
	require.Equal(t, info.Salt, proto.GetSalt())
	greeting, err := proto.makeHandshakeV10Payload()
	require.NoError(t, err)
	end := bytes.IndexByte(greeting[1:], 0)
	require.GreaterOrEqual(t, end, 0)
	require.Equal(t, info.ConnectionID, binary.LittleEndian.Uint32(greeting[end+2:]))
}

func TestMysqlProtocolReceiveExtraInfoLateFirstByte(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		rm := &RoutineManager{clients: make(map[*Conn]*Routine), routinesByConnID: make(map[uint32]*Routine)}
		open := func(peer string) (net.Conn, *Conn, *MysqlProtocolImpl) {
			client, server := net.Pipe()
			t.Cleanup(func() {
				client.Close()
				server.Close()
			})
			conn := &Conn{conn: server, remoteAddr: peer}
			ses, _ := newObservedProtocolSession()
			ses.setRoutineManager(rm)
			proto := &MysqlProtocolImpl{
				ctx: context.Background(), ses: ses, tcpConn: conn, connectionID: 42,
				salt: []byte("01234567890123456789"), io: gIO, SV: &config.FrontendParameters{},
			}
			return client, conn, proto
		}
		connect := func(peer string, delay time.Duration, id uint32) *Conn {
			client, conn, proto := open(peer)
			info := proxy.ExtraInfo{ConnectionID: id, Salt: []byte("12345678901234567890")}
			wire, err := info.Encode()
			require.NoError(t, err)
			// If the CN falls back early, don't leave the delayed writer blocked.
			require.NoError(t, client.SetWriteDeadline(time.Now().Add(time.Second)))
			done := make(chan error, 1)
			go func() {
				time.Sleep(delay)
				_, err := client.Write(wire)
				done <- err
			}()
			readErr := proto.receiveExtraInfo(conn)
			writeErr := <-done
			require.NoError(t, readErr)
			greeting, err := proto.makeHandshakeV10Payload()
			require.NoError(t, err)
			end := bytes.IndexByte(greeting[1:], 0)
			require.GreaterOrEqual(t, end, 0)
			require.Equal(t, id, binary.LittleEndian.Uint32(greeting[end+2:]))
			require.NoError(t, writeErr)
			require.True(t, proto.ses.fromProxy)
			require.Equal(t, info.Salt, proto.GetSalt())
			rt := NewRoutine(context.Background(), proto, proto.SV)
			t.Cleanup(rt.releaseRoutineCtx)
			rt.setSession(proto.ses)
			rm.setRoutine(conn, id, rt)
			return conn
		}
		direct := func(peer string, wait time.Duration) {
			_, conn, proto := open(peer)
			start := time.Now()
			require.NoError(t, proto.receiveExtraInfo(conn))
			require.Equal(t, wait, time.Since(start))
			require.False(t, proto.ses.fromProxy)
			require.Equal(t, uint32(42), proto.ConnectionID())
			require.Equal(t, []byte("01234567890123456789"), proto.GetSalt())
		}

		direct("192.0.2.10:50000", defaultSaltReadTimeout)
		first := connect("192.0.2.10:50001", 0, 98)
		second := connect("[::ffff:192.0.2.10]:50002", defaultSaltReadTimeout+50*time.Millisecond, 99)
		rm.deleteRoutine(first)
		direct("/tmp/mysql.sock", defaultSaltReadTimeout)
		direct("192.0.2.11:50003", defaultSaltReadTimeout)
		direct("192.0.2.10:50004", 500*time.Millisecond)
		// The same address on another CN has no history.
		other := &RoutineManager{}
		require.Equal(t, defaultSaltReadTimeout, other.proxyProbeTimeout(second.proxyPeer))
		rm.deleteRoutine(second)
		direct("192.0.2.10:50005", defaultSaltReadTimeout)
		require.Empty(t, rm.proxyPeers)
	})
}

func TestMysqlProtocolReceiveExtraInfoStalledFrame(t *testing.T) {
	client, server := net.Pipe()
	defer client.Close()
	defer server.Close()
	done := make(chan error, 1)
	go func() {
		_, err := client.Write([]byte{1})
		done <- err
	}()
	ses, _ := newObservedProtocolSession()
	proto := &MysqlProtocolImpl{ctx: context.Background(), ses: ses}
	err := proto.receiveExtraInfo(&Conn{conn: server})
	require.Error(t, err)
	require.NoError(t, <-done)
	require.False(t, ses.fromProxy)
}

func TestMysqlProtocolReceiveExtraInfoLogLevel(t *testing.T) {
	t.Run("timeout is debug", func(t *testing.T) {
		clientConn, serverConn := net.Pipe()
		defer clientConn.Close()
		defer serverConn.Close()

		ses, logs := newObservedProtocolSession()
		proto := &MysqlProtocolImpl{
			ctx: context.Background(),
			ses: ses,
		}
		require.NoError(t, proto.receiveExtraInfo(&Conn{conn: serverConn}))

		entries := logs.FilterMessage("cannot get salt, maybe not use proxy").All()
		require.Len(t, entries, 1)
		require.Equal(t, zap.DebugLevel, entries[0].Level)

		writeErr := make(chan error, 1)
		go func() {
			time.Sleep(10 * time.Millisecond)
			_, err := clientConn.Write([]byte{1})
			writeErr <- err
		}()
		var buf [1]byte
		_, err := serverConn.Read(buf[:])
		require.NoError(t, err, "ExtraInfo timeout must not leak into the MySQL handshake")
		require.NoError(t, <-writeErr)
	})

	t.Run("malformed extra info is error", func(t *testing.T) {
		clientConn, serverConn := net.Pipe()
		defer clientConn.Close()
		defer serverConn.Close()

		writeErr := make(chan error, 1)
		go func() {
			_, err := clientConn.Write([]byte{1, 0, 0xff})
			writeErr <- err
		}()

		ses, logs := newObservedProtocolSession()
		proto := &MysqlProtocolImpl{
			ctx: context.Background(),
			ses: ses,
		}
		require.Error(t, proto.receiveExtraInfo(&Conn{conn: serverConn}))
		require.NoError(t, <-writeErr)

		entries := logs.FilterMessage("failed to get extra info").All()
		require.Len(t, entries, 1)
		require.Equal(t, zap.ErrorLevel, entries[0].Level)
	})
}

func TestMysqlProtocolReceiveExtraInfoSaltValidation(t *testing.T) {
	originalSalt := []byte("01234567890123456789")
	tests := []struct {
		name      string
		wire      []byte
		info      proxy.ExtraInfo
		validSalt bool
	}{
		{name: "empty extra info", wire: []byte{0, 0}},
		{name: "short salt", info: proxy.ExtraInfo{Salt: []byte("12345678"), ConnectionID: 99, InternalConn: true}},
		{name: "valid salt", info: proxy.ExtraInfo{Salt: []byte("12345678901234567890"), ConnectionID: 99, InternalConn: true}, validSalt: true},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			wire := tc.wire
			if wire == nil {
				var err error
				wire, err = tc.info.Encode()
				require.NoError(t, err)
			}
			conn := &Conn{conn: &testConn{data: wire}, remoteAddr: "192.0.2.11:50006"}
			ses, logs := newObservedProtocolSession()
			proto := &MysqlProtocolImpl{
				ctx:          context.Background(),
				ses:          ses,
				tcpConn:      conn,
				salt:         append([]byte(nil), originalSalt...),
				connectionID: 42,
				io:           gIO,
				SV:           &config.FrontendParameters{},
			}

			err := proto.receiveExtraInfo(conn)
			require.Equal(t, tc.validSalt, conn.proxyPeer.IsValid())
			if tc.validSalt {
				require.NoError(t, err)
				require.Equal(t, tc.info.Salt, proto.GetSalt())
				require.Equal(t, tc.info.ConnectionID, proto.connectionID)
				require.True(t, ses.fromProxy)
				require.Equal(t, ConnTypeInternal, ses.connType)
			} else {
				require.Error(t, err)
				require.Equal(t, originalSalt, proto.GetSalt())
				require.Equal(t, uint32(42), proto.connectionID)
				require.False(t, ses.fromProxy)
				require.Len(t, logs.FilterMessage("invalid proxy salt length").All(), 1)
			}
			handshake, err := proto.makeHandshakeV10Payload()
			require.NoError(t, err)
			require.NotEmpty(t, handshake)
		})
	}
}

func TestMysqlProtocolWriteHandshakeAfterKillConnection(t *testing.T) {
	parameters := &config.FrontendParameters{}
	proto := NewMysqlClientProtocol("", 42, &Conn{conn: &testConn{}}, 0, parameters)
	routine := NewRoutine(context.Background(), proto, parameters)
	require.Len(t, proto.GetSalt(), 20)

	done := make(chan struct{})
	go func() {
		routine.killConnection(false)
		close(done)
	}()
	<-done
	require.Empty(t, proto.GetSalt())
	require.ErrorContains(t, proto.WriteHandshake(), "connection closed before handshake")
}

func TestMysqlProtocolWriteHandshakeRejectsInvalidSalt(t *testing.T) {
	parameters := &config.FrontendParameters{}
	proto := NewMysqlClientProtocol("", 42, &Conn{conn: &testConn{}}, 0, parameters)
	proto.SetSalt(nil)
	require.ErrorContains(t, proto.WriteHandshake(), "invalid handshake salt length")
}

type handshakeBlockingIO struct {
	IOPackage
	entered chan struct{}
	release chan struct{}
	once    sync.Once
}

func (b *handshakeBlockingIO) WriteUint8(data []byte, pos int, value uint8) int {
	b.once.Do(func() {
		close(b.entered)
		<-b.release
	})
	return b.IOPackage.WriteUint8(data, pos, value)
}

func TestMysqlProtocolHandshakeSaltSnapshotSurvivesClose(t *testing.T) {
	parameters := &config.FrontendParameters{}
	proto := NewMysqlClientProtocol("", 42, &Conn{conn: &testConn{}}, 0, parameters)
	routine := NewRoutine(context.Background(), proto, parameters)
	blockingIO := &handshakeBlockingIO{
		IOPackage: gIO,
		entered:   make(chan struct{}),
		release:   make(chan struct{}),
	}
	proto.io = blockingIO
	release := sync.OnceFunc(func() { close(blockingIO.release) })
	t.Cleanup(release)

	type result struct {
		payload []byte
		err     error
	}
	handshakeDone := make(chan result, 1)
	go func() {
		payload, err := proto.makeHandshakeV10Payload()
		handshakeDone <- result{payload: payload, err: err}
	}()
	<-blockingIO.entered

	closeDone := make(chan struct{})
	go func() {
		routine.killConnection(false)
		close(closeDone)
	}()
	select {
	case <-closeDone:
	case <-time.After(5 * time.Second):
		t.Fatal("closing the connection waited for handshake construction")
	}
	release()
	res := <-handshakeDone
	require.NoError(t, res.err)
	require.NotEmpty(t, res.payload)
	require.Empty(t, proto.GetSalt())
}

func registerConn(clientConn net.Conn) {
	mysqlDriver.RegisterDialContext("custom", func(ctx context.Context, addr string) (net.Conn, error) {
		return clientConn, nil
	})
}
func createInnerServer() *MOServer {

	rm := getRtMgr("")
	pu := getPu("")
	mo := &MOServer{
		addr:    "",
		uaddr:   pu.SV.UnixSocketAddress,
		rm:      rm,
		pu:      pu,
		handler: rm.Handler,
	}
	mo.running = true
	return mo
}

func stubEmptyRewriteRuleCache(t *testing.T) {
	t.Helper()
	previous := NewBackgroundExec
	NewBackgroundExec = func(context.Context, FeSession, ...*BackgroundExecOption) BackgroundExec {
		bh := &backgroundExecTest{}
		bh.init()
		bh.beforeExec = func(sql string) {
			if strings.HasPrefix(sql, "select role_id, rule_name, `rule` from") {
				bh.sql2result[sql] = newMrsForRewriteRules(nil)
			}
		}
		return bh
	}
	t.Cleanup(func() { NewBackgroundExec = previous })
}

func startInnerServer(conn net.Conn) {

	mo := createInnerServer()
	mo.handleConn(context.Background(), conn)
}

func TestMysqlClientProtocol_Handshake(t *testing.T) {
	//client connection method: mysql -h 127.0.0.1 -P 6001 --default-auth=mysql_native_password -uroot -p
	//client connect
	//ion method: mysql -h 127.0.0.1 -P 6001 -udump -p
	clientConn, serverConn := net.Pipe()
	defer serverConn.Close()
	defer clientConn.Close()
	registerConn(clientConn)
	var db *sql.DB
	var err error
	//before anything using the configuration
	pu := config.NewParameterUnit(&config.FrontendParameters{}, nil, nil, nil)
	_, err = toml.DecodeFile("test/system_vars_config.toml", pu.SV)
	require.NoError(t, err)
	pu.SV.SkipCheckUser = true
	pu.SV.KillRountinesInterval = 0
	setSessionAlloc("", NewLeakCheckAllocator())
	setPu("", pu)

	ctx := context.WithValue(context.TODO(), config.ParameterUnitKey, pu)

	// A mock autoincrcache manager.
	acim := &defines.AutoIncrCacheManager{}
	setAicm("", acim)
	rm, _ := NewRoutineManager(ctx, "")
	setRtMgr("", rm)

	wg := sync.WaitGroup{}
	wg.Add(1)

	//running server
	go func() {
		defer wg.Done()
		startInnerServer(serverConn)
	}()

	require.Eventually(t, func() bool {
		var openErr error
		db, openErr = openDbConn(t, 6001)
		return openErr == nil
	}, time.Second, 10*time.Millisecond)
	require.NotNil(t, db)

	closeDbConn(t, db)
	clientConn.Close()
	serverConn.Close()
	wg.Wait()
}

func newMrsForConnectionId(rows [][]interface{}) *MysqlResultSet {
	mrs := &MysqlResultSet{}

	col1 := &MysqlColumn{}
	col1.SetName("connection_id")
	col1.SetColumnType(defines.MYSQL_TYPE_LONGLONG)

	mrs.AddColumn(col1)

	for _, row := range rows {
		mrs.AddRow(row)
	}

	return mrs
}

func newMrsForSleep(rows [][]interface{}) *MysqlResultSet {
	mrs := &MysqlResultSet{}

	col1 := &MysqlColumn{}
	col1.SetName("sleep")
	col1.SetColumnType(defines.MYSQL_TYPE_TINY)

	mrs.AddColumn(col1)

	for _, row := range rows {
		mrs.AddRow(row)
	}

	return mrs
}

func TestKill(t *testing.T) {
	//client connection method: mysql -h 127.0.0.1 -P 6001 --default-auth=mysql_native_password -uroot -p
	//client connect
	//ion method: mysql -h 127.0.0.1 -P 6001 -udump -p

	clientConn, serverConn := net.Pipe()
	defer serverConn.Close()
	defer clientConn.Close()
	registerConn(clientConn)

	ctrl := gomock.NewController(t)
	defer ctrl.Finish()
	var dbConnPool, dbConnPool2 *sql.DB
	var conn1, conn2 *sql.Conn
	var err error
	var connIdRow *sql.Row

	//before anything using the configuration
	eng := mock_frontend.NewMockEngine(ctrl)
	eng.EXPECT().New(gomock.Any(), gomock.Any()).Return(nil).AnyTimes()
	eng.EXPECT().Hints().Return(engine.Hints{CommitOrRollbackTimeout: time.Second * 10}).AnyTimes()

	txnClient := mock_frontend.NewMockTxnClient(ctrl)
	txnClient.EXPECT().New(gomock.Any(), gomock.Any(), gomock.Any()).DoAndReturn(
		func(ctx context.Context, commitTS any, options ...any) (client.TxnOperator, error) {
			txnOp := newTestTxnOp()
			return txnOp, nil
		}).AnyTimes()
	pu, err := getParameterUnit("test/system_vars_config.toml", eng, txnClient)
	require.NoError(t, err)
	pu.SV.SkipCheckUser = true
	pu.SV.KillRountinesInterval = 0
	setPu("", pu)
	setSessionAlloc("", NewLeakCheckAllocator())
	sql1 := "select connection_id();"
	var sql2, sql3, sql4 string

	noResultSet := make(map[string]bool)
	resultSet := make(map[string]*result)
	resultSet[sql1] = &result{
		gen: func(ses *Session) *MysqlResultSet {
			mrs := newMrsForConnectionId([][]interface{}{
				{ses.GetConnectionID()},
			})
			return mrs
		},
		isSleepSql: false,
	}

	sql5 := "select sleep(30);"
	resultSet[sql5] = &result{
		gen: func(ses *Session) *MysqlResultSet {
			return newMrsForSleep([][]interface{}{
				{uint8(0)},
			})
		},
		isSleepSql: true,
		seconds:    30,
		startedCh:  make(chan struct{}, 1),
	}

	sql6 := "select sleep(30);"
	resultSet[sql6] = &result{
		gen: func(ses *Session) *MysqlResultSet {
			return newMrsForSleep([][]interface{}{
				{uint8(0)},
			})
		},
		isSleepSql: true,
		seconds:    30,
		startedCh:  make(chan struct{}, 1),
	}

	var wrapperStubFunc = func(execCtx *ExecCtx, db string, user string, eng engine.Engine, proc *process.Process, ses *Session) ([]ComputationWrapper, error) {
		var cw []ComputationWrapper = nil
		var stmts []tree.Statement = nil
		var cmdFieldStmt *InternalCmdFieldList
		var err error
		if isCmdFieldListSql(execCtx.input.getSql()) {
			cmdFieldStmt, err = parseCmdFieldList(execCtx.reqCtx, execCtx.input.getSql())
			if err != nil {
				return nil, err
			}
			stmts = append(stmts, cmdFieldStmt)
		} else {
			stmts, err = parsers.Parse(execCtx.reqCtx, dialect.MYSQL, execCtx.input.getSql(), 1)
			if err != nil {
				return nil, err
			}
		}

		for _, stmt := range stmts {
			cw = append(cw, newMockWrapper(ctrl, ses, resultSet, noResultSet, execCtx.input.getSql(), stmt, proc))
		}
		return cw, nil
	}

	bhStub := gostub.Stub(&GetComputationWrapper, wrapperStubFunc)
	defer bhStub.Reset()

	ctx := context.WithValue(context.TODO(), config.ParameterUnitKey, pu)
	// A mock autoincrcache manager.
	acim := &defines.AutoIncrCacheManager{}
	setAicm("", acim)
	temp, _ := NewRoutineManager(ctx, "")
	setRtMgr("", temp)

	wg := sync.WaitGroup{}
	wg.Add(1)
	mo := createInnerServer()

	//running server
	go func() {
		defer wg.Done()
		mo.handleConn(ctx, serverConn)
	}()

	dbConnPool, err = openDbConn(t, 6001)
	require.NoError(t, err)
	dbConnPool.SetConnMaxLifetime(time.Minute * 3)
	dbConnPool.SetMaxIdleConns(2)
	dbConnPool.SetMaxOpenConns(2)
	logutil.Infof("open conn1")
	waitForConn := func(db *sql.DB) *sql.Conn {
		var (
			conn    *sql.Conn
			connErr error
		)
		require.Eventually(t, func() bool {
			conn, connErr = db.Conn(ctx)
			return connErr == nil
		}, 5*time.Second, 10*time.Millisecond)
		require.NoError(t, connErr)
		return conn
	}
	conn1 = waitForConn(dbConnPool)
	logutil.Infof("open conn1 done")

	logutil.Infof("open conn2")
	clientConn2, serverConn2 := net.Pipe()
	defer serverConn2.Close()
	defer clientConn2.Close()
	wg.Add(1)
	go func() {
		defer wg.Done()
		mo.handleConn(ctx, serverConn2)
	}()

	registerConn(clientConn2)
	dbConnPool2, err = openDbConn(t, 6001)
	require.NoError(t, err)
	dbConnPool2.SetConnMaxLifetime(time.Minute * 3)
	dbConnPool2.SetMaxIdleConns(2)
	dbConnPool2.SetMaxOpenConns(2)

	conn2 = waitForConn(dbConnPool2)
	logutil.Infof("open conn2 done")
	stubEmptyRewriteRuleCache(t)

	logutil.Infof("get the connection id of conn1")
	//get the connection id of conn1
	var conn1Id uint64
	connIdRow = conn1.QueryRowContext(ctx, sql1)
	err = connIdRow.Scan(&conn1Id)
	require.NoError(t, err)
	logutil.Infof("get the connection id of conn1 done")

	logutil.Infof("get the connection id of conn2")
	//get the connection id of conn2
	var conn2Id uint64
	connIdRow = conn2.QueryRowContext(ctx, sql1)
	err = connIdRow.Scan(&conn2Id)
	require.NoError(t, err)
	logutil.Infof("get the connection id of conn2 done")
	logutil.Infof("conn==>%v %v", conn1Id, conn2Id)
	// SkipCheckUser bypasses catalog authentication in this protocol fixture.
	// Install the authenticated administrator identities required by KILL.
	for _, id := range []uint32{uint32(conn1Id), uint32(conn2Id)} {
		temp.getRoutineByConnID(id).getSession().SetTenantInfo(killTestIdentity("sys", 0, "root", 0, "moadmin"))
	}

	wgSleep := sync.WaitGroup{}
	wgSleep.Add(1)

	//===================================
	//connection 1 exec : select sleep(30);
	go func() {
		defer wgSleep.Done()
		var resultId int
		logutil.Infof("conn1 sleep(30)")
		connIdRow = conn1.QueryRowContext(ctx, sql5)
		//find race on err here
		err := connIdRow.Scan(&resultId)
		require.NoError(t, err)
		logutil.Infof("conn1 sleep(30) done")
	}()

	waitForQueryStart := func(ch <-chan struct{}) {
		select {
		case <-ch:
		case <-time.After(time.Second):
			require.FailNow(t, "waitForQueryStart", "sleep query did not start before timeout")
		}
	}

	waitForQueryStart(resultSet[sql5].startedCh)

	logutil.Infof("conn2 kill query on conn1")
	//conn2 kills the query
	sql3 = fmt.Sprintf("kill query %d;", conn1Id)
	noResultSet[sql3] = true
	_, err = conn2.ExecContext(ctx, sql3)
	require.NoError(t, err)
	logutil.Infof("conn2 kill query on conn1: KILL query done")

	//check killed result
	wgSleep.Wait()
	res := resultSet[sql5]
	require.Equal(t, res.resultX.Load(), contextCancel)
	logutil.Infof("conn2 kill query on conn1 done")

	//================================

	//connection 1 exec : select sleep(30);
	res = resultSet[sql6]
	res.startedCh = make(chan struct{}, 1)
	res.resultX.Store(0)

	wgSleep2 := sync.WaitGroup{}
	wgSleep2.Add(1)
	go func() {
		defer wgSleep2.Done()
		var resultId int
		logutil.Infof("conn1 sleep(30) 2")
		connIdRow = conn1.QueryRowContext(ctx, sql6)
		err := connIdRow.Scan(&resultId)
		require.NoError(t, err)
		logutil.Infof("conn1 sleep(30) 2 done")
	}()

	waitForQueryStart(res.startedCh)

	logutil.Infof("conn2 kill conn1")
	//conn2 kills the connection 1
	sql2 = fmt.Sprintf("kill %d;", conn1Id)
	noResultSet[sql2] = true
	_, err = conn2.ExecContext(ctx, sql2)
	require.NoError(t, err)
	logutil.Infof("conn2 kill conn1 : KILL connection done")

	//check killed result
	wgSleep2.Wait()
	res = resultSet[sql6]
	require.Equal(t, res.resultX.Load(), contextCancel)
	logutil.Infof("conn2 kill conn1 done")

	logutil.Infof("conn1 test itself after being killed")
	//==============================
	//conn 1 is killed by conn2
	//check conn1 is disconnected or not
	err = conn1.PingContext(ctx)
	require.Error(t, err)
	logutil.Infof("conn1 test itself after being killed done")

	//==============================

	logutil.Infof("conn2 kill itself")
	//conn2 kills itself
	sql4 = fmt.Sprintf("kill %d;", conn2Id)
	noResultSet[sql4] = true
	_, err = conn2.ExecContext(ctx, sql4)
	require.NoError(t, err)
	logutil.Infof("conn2 kill itself done")

	//close server

	logutil.Infof("close conn1,conn2")
	//close the connection
	//require.NoError(t, conn1.Close())
	//require.NoError(t, conn2.Close())
	require.NoError(t, dbConnPool.Close())
	require.NoError(t, dbConnPool2.Close())
	logutil.Infof("close conn1,conn2 done")

	serverConn.Close()
	clientConn.Close()
	serverConn2.Close()
	clientConn2.Close()
	wg.Wait()
}

func TestReadIntLenEnc(t *testing.T) {
	var intEnc MysqlProtocolImpl
	var data = make([]byte, 24)
	var cases = [][]uint64{
		{0, 123, 250},
		{251, 10000, 1<<16 - 1},
		{1 << 16, 1<<16 + 10000, 1<<24 - 1},
		{1 << 24, 1<<24 + 10000, 1<<64 - 1},
	}
	var caseLens = []int{1, 3, 4, 9}
	for j := 0; j < len(cases); j++ {
		for i := 0; i < len(cases[j]); i++ {
			value := cases[j][i]
			p1 := intEnc.writeIntLenEnc(data, 0, value)
			val, p2, ok := intEnc.readIntLenEnc(data, 0)
			if !ok || p1 != caseLens[j] || p1 != p2 || val != value {
				t.Errorf("IntLenEnc %d failed.", value)
				break
			}
			_, _, ok = intEnc.readIntLenEnc(data[0:caseLens[j]-1], 0)
			if ok {
				t.Errorf("read IntLenEnc failed.")
				break
			}
		}
	}
}

func TestReadCountOfBytes(t *testing.T) {
	var client MysqlProtocolImpl
	var data = make([]byte, 24)
	var length = 10
	for i := 0; i < length; i++ {
		data[i] = byte(length - i)
	}

	r, pos, ok := client.readCountOfBytes(data, 0, length)
	if !ok || pos != length {
		t.Error("read bytes failed.")
		return
	}

	for i := 0; i < length; i++ {
		if r[i] != data[i] {
			t.Error("read != write")
			break
		}
	}

	_, _, ok = client.readCountOfBytes(data, 0, 100)
	if ok {
		t.Error("read bytes failed.")
		return
	}

	_, pos, ok = client.readCountOfBytes(data, 0, 0)
	if !ok || pos != 0 {
		t.Error("read bytes failed.")
		return
	}
}

func TestReadStringFix(t *testing.T) {
	var client MysqlProtocolImpl
	var data = make([]byte, 24)
	var length = 10
	var s = "haha, test read string fix function"
	pos := client.writeStringFix(data, 0, s, length)
	if pos != length {
		t.Error("write string fix failed.")
		return
	}
	var x string
	var ok bool

	x, pos, ok = client.readStringFix(data, 0, length)
	if !ok || pos != length || x != s[0:length] {
		t.Error("read string fix failed.")
		return
	}
	var sLen = []int{
		length + 10,
		length + 20,
		length + 30,
	}
	for i := 0; i < len(sLen); i++ {
		x, pos, ok = client.readStringFix(data, 0, sLen[i])
		if ok && pos == sLen[i] && x == s[0:sLen[i]] {
			t.Error("read string fix failed.")
			return
		}
	}

	//empty string
	pos = client.writeStringFix(data, 0, s, 0)
	if pos != 0 {
		t.Error("write string fix failed.")
		return
	}

	x, pos, ok = client.readStringFix(data, 0, 0)
	if !ok || pos != 0 || x != "" {
		t.Error("read string fix failed.")
		return
	}
}

func TestReadStringNUL(t *testing.T) {
	var client MysqlProtocolImpl
	var data = make([]byte, 24)
	var length = 10
	var s = "haha, test read string fix function"
	pos := client.writeStringNUL(data, 0, s[0:length])
	if pos != length+1 {
		t.Error("write string NUL failed.")
		return
	}
	var x string
	var ok bool

	x, pos, ok = client.readStringNUL(data, 0)
	if !ok || pos != length+1 || x != s[0:length] {
		t.Error("read string NUL failed.")
		return
	}
	var sLen = []int{
		length + 10,
		length + 20,
		length + 30,
	}
	for i := 0; i < len(sLen); i++ {
		x, pos, ok = client.readStringNUL(data, 0)
		if ok && pos == sLen[i]+1 && x == s[0:sLen[i]] {
			t.Error("read string NUL failed.")
			return
		}
	}
}

func TestReadStringLenEnc(t *testing.T) {
	var client MysqlProtocolImpl
	var data = make([]byte, 24)
	var length = 10
	var s = "haha, test read string fix function"
	pos := client.writeStringLenEnc(data, 0, s[0:length])
	if pos != length+1 {
		t.Error("write string lenenc failed.")
		return
	}
	var x string
	var ok bool

	x, pos, ok = client.readStringLenEnc(data, 0)
	if !ok || pos != length+1 || x != s[0:length] {
		t.Error("read string lenenc failed.")
		return
	}

	//empty string
	pos = client.writeStringLenEnc(data, 0, s[0:0])
	if pos != 1 {
		t.Error("write string lenenc failed.")
		return
	}

	x, pos, ok = client.readStringLenEnc(data, 0)
	if !ok || pos != 1 || x != s[0:0] {
		t.Error("read string lenenc failed.")
		return
	}
}

func makeMysqlBoolResultSet() *MysqlResultSet {
	var rs = &MysqlResultSet{}

	name := "Bool"

	mysqlCol := new(MysqlColumn)
	mysqlCol.SetName(name)
	mysqlCol.SetOrgName(name + "OrgName")
	mysqlCol.SetColumnType(defines.MYSQL_TYPE_BOOL)
	mysqlCol.SetSchema(name + "Schema")
	mysqlCol.SetTable(name + "Table")
	mysqlCol.SetOrgTable(name + "Table")
	mysqlCol.SetCharset(uint16(Utf8mb4CollationID))

	rs.AddColumn(mysqlCol)
	var cases = []bool{true, false}
	for _, v := range cases {
		var data = make([]interface{}, 1)
		data[0] = v
		rs.AddRow(data)
	}

	return rs
}

func makeMysqlBitResultSet() *MysqlResultSet {
	var rs = &MysqlResultSet{}

	name := "Bit"

	mysqlCol := new(MysqlColumn)
	mysqlCol.SetName(name)
	mysqlCol.SetOrgName(name + "OrgName")
	mysqlCol.SetColumnType(defines.MYSQL_TYPE_BIT)
	mysqlCol.SetSchema(name + "Schema")
	mysqlCol.SetTable(name + "Table")
	mysqlCol.SetOrgTable(name + "Table")
	mysqlCol.SetCharset(uint16(Utf8mb4CollationID))
	mysqlCol.SetLength(32)
	rs.AddColumn(mysqlCol)
	var cases = []uint64{0x0000FFFF, 0xFFFF0000}
	for _, v := range cases {
		var data = make([]interface{}, 1)
		data[0] = v
		rs.AddRow(data)
	}

	return rs
}

func makeMysqlRowIdResultSet() *MysqlResultSet {
	var rs = &MysqlResultSet{}

	name := "Rowid"

	mysqlCol := new(MysqlColumn)
	mysqlCol.SetName(name)
	mysqlCol.SetOrgName(name + "OrgName")
	mysqlCol.SetColumnType(defines.MYSQL_TYPE_VARCHAR)
	mysqlCol.SetSchema(name + "Schema")
	mysqlCol.SetTable(name + "Table")
	mysqlCol.SetOrgTable(name + "Table")
	mysqlCol.SetCharset(uint16(Utf8mb4CollationID))
	rs.AddColumn(mysqlCol)

	var cases = []types.Rowid{}
	for i := 0; i < 8; i++ {
		rid1 := types.Rowid{}
		rid1[i] = byte('a' + i)
		cases = append(cases, rid1)
	}
	for _, v := range cases {
		var data = make([]interface{}, 1)
		data[0] = v
		rs.AddRow(data)
	}

	return rs
}

func makeMysqlJsonResultSet() *MysqlResultSet {
	var rs = &MysqlResultSet{}

	name := "Json"

	mysqlCol := new(MysqlColumn)
	mysqlCol.SetName(name)
	mysqlCol.SetOrgName(name + "OrgName")
	mysqlCol.SetColumnType(defines.MYSQL_TYPE_JSON)
	mysqlCol.SetSchema(name + "Schema")
	mysqlCol.SetTable(name + "Table")
	mysqlCol.SetOrgTable(name + "Table")
	mysqlCol.SetCharset(uint16(Utf8mb4CollationID))
	rs.AddColumn(mysqlCol)

	var cases = []bytejson.ByteJson{}
	for i := 0; i < 8; i++ {
		json, _ := bytejson.CreateByteJSON("abc")
		cases = append(cases, json)
	}
	for _, v := range cases {
		var data = make([]interface{}, 1)
		data[0] = v
		rs.AddRow(data)
	}

	return rs
}

func makeMysqlDecimalResultSet() *MysqlResultSet {
	var rs = &MysqlResultSet{}

	name := "Decimal"

	mysqlCol := new(MysqlColumn)
	mysqlCol.SetName(name)
	mysqlCol.SetOrgName(name + "OrgName")
	mysqlCol.SetColumnType(defines.MYSQL_TYPE_DECIMAL)
	mysqlCol.SetSchema(name + "Schema")
	mysqlCol.SetTable(name + "Table")
	mysqlCol.SetOrgTable(name + "Table")
	mysqlCol.SetCharset(uint16(Utf8mb4CollationID))

	rs.AddColumn(mysqlCol)
	var cases = []types.Decimal64{0x0000FFFF, 0xFFFF0000}
	for _, v := range cases {
		var data = make([]interface{}, 1)
		data[0] = v
		rs.AddRow(data)
	}

	return rs
}

func makeMysqlUUIDResultSet() *MysqlResultSet {
	var rs = &MysqlResultSet{}

	name := "uuid"

	mysqlCol := new(MysqlColumn)
	mysqlCol.SetName(name)
	mysqlCol.SetOrgName(name + "OrgName")
	mysqlCol.SetColumnType(defines.MYSQL_TYPE_UUID)
	mysqlCol.SetSchema(name + "Schema")
	mysqlCol.SetTable(name + "Table")
	mysqlCol.SetOrgTable(name + "Table")
	mysqlCol.SetCharset(uint16(Utf8mb4CollationID))

	rs.AddColumn(mysqlCol)
	var cases = []types.Uuid{}
	for i := 0; i < 4; i++ {
		uid := types.Uuid{}
		uid[i] = byte('a' + i)
		cases = append(cases, uid)
	}
	for _, v := range cases {
		var data = make([]interface{}, 1)
		data[0] = v
		rs.AddRow(data)
	}

	return rs
}

func makeMysqlTinyIntResultSet(unsigned bool) *MysqlResultSet {
	var rs = &MysqlResultSet{}

	name := "Tiny"
	if unsigned {
		name = name + "Uint"
	} else {
		name = name + "Int"
	}

	mysqlCol := new(MysqlColumn)
	mysqlCol.SetName(name)
	mysqlCol.SetOrgName(name + "OrgName")
	mysqlCol.SetColumnType(defines.MYSQL_TYPE_TINY)
	mysqlCol.SetSchema(name + "Schema")
	mysqlCol.SetTable(name + "Table")
	mysqlCol.SetOrgTable(name + "Table")
	mysqlCol.SetCharset(uint16(Utf8mb4CollationID))
	mysqlCol.SetSigned(!unsigned)

	rs.AddColumn(mysqlCol)
	if unsigned {
		var cases = []uint8{0, 1, 254, 255}
		for _, v := range cases {
			var data = make([]interface{}, 1)
			data[0] = v
			rs.AddRow(data)
		}
	} else {
		var cases = []int8{-128, -127, 127}
		for _, v := range cases {
			var data = make([]interface{}, 1)
			data[0] = v
			rs.AddRow(data)
		}
	}

	return rs
}

func makeMysqlShortResultSet(unsigned bool) *MysqlResultSet {
	var rs = &MysqlResultSet{}

	name := "Short"
	if unsigned {
		name = name + "Uint"
	} else {
		name = name + "Int"
	}
	mysqlCol := new(MysqlColumn)
	mysqlCol.SetName(name)
	mysqlCol.SetOrgName(name + "OrgName")
	mysqlCol.SetColumnType(defines.MYSQL_TYPE_SHORT)
	mysqlCol.SetSchema(name + "Schema")
	mysqlCol.SetTable(name + "Table")
	mysqlCol.SetOrgTable(name + "Table")
	mysqlCol.SetCharset(uint16(Utf8mb4CollationID))
	mysqlCol.SetSigned(!unsigned)

	rs.AddColumn(mysqlCol)
	if unsigned {
		var cases = []uint16{0, 1, 254, 255, 65535}
		for _, v := range cases {
			var data = make([]interface{}, 1)
			data[0] = v
			rs.AddRow(data)
		}
	} else {
		var cases = []int16{-32768, 0, 32767}
		for _, v := range cases {
			var data = make([]interface{}, 1)
			data[0] = v
			rs.AddRow(data)
		}
	}

	return rs
}

func makeMysqlLongResultSet(unsigned bool) *MysqlResultSet {
	var rs = &MysqlResultSet{}

	name := "Long"
	if unsigned {
		name = name + "Uint"
	} else {
		name = name + "Int"
	}
	mysqlCol := new(MysqlColumn)
	mysqlCol.SetName(name)
	mysqlCol.SetOrgName(name + "OrgName")
	mysqlCol.SetColumnType(defines.MYSQL_TYPE_LONG)
	mysqlCol.SetSchema(name + "Schema")
	mysqlCol.SetTable(name + "Table")
	mysqlCol.SetOrgTable(name + "Table")
	mysqlCol.SetCharset(uint16(Utf8mb4CollationID))
	mysqlCol.SetSigned(!unsigned)

	rs.AddColumn(mysqlCol)
	if unsigned {
		var cases = []uint32{0, 4294967295}
		for _, v := range cases {
			var data = make([]interface{}, 1)
			data[0] = v
			rs.AddRow(data)
		}
	} else {
		var cases = []int32{-2147483648, 0, 2147483647}
		for _, v := range cases {
			var data = make([]interface{}, 1)
			data[0] = v
			rs.AddRow(data)
		}
	}

	return rs
}

func makeMysqlLongLongResultSet(unsigned bool) *MysqlResultSet {
	var rs = &MysqlResultSet{}

	name := "LongLong"
	if unsigned {
		name = name + "Uint"
	} else {
		name = name + "Int"
	}
	mysqlCol := new(MysqlColumn)
	mysqlCol.SetName(name)
	mysqlCol.SetOrgName(name + "OrgName")
	mysqlCol.SetColumnType(defines.MYSQL_TYPE_LONGLONG)
	mysqlCol.SetSchema(name + "Schema")
	mysqlCol.SetTable(name + "Table")
	mysqlCol.SetOrgTable(name + "Table")
	mysqlCol.SetCharset(uint16(Utf8mb4CollationID))
	mysqlCol.SetSigned(!unsigned)

	rs.AddColumn(mysqlCol)
	if unsigned {
		var cases = []uint64{0, 4294967295, 18446744073709551615}
		for _, v := range cases {
			var data = make([]interface{}, 1)
			data[0] = v
			rs.AddRow(data)
		}
	} else {
		var cases = []int64{-9223372036854775808, 0, 9223372036854775807}
		for _, v := range cases {
			var data = make([]interface{}, 1)
			data[0] = v
			rs.AddRow(data)
		}
	}

	return rs
}

func makeMysqlInt24ResultSet(unsigned bool) *MysqlResultSet {
	var rs = &MysqlResultSet{}

	name := "Int24"
	if unsigned {
		name = name + "Uint"
	} else {
		name = name + "Int"
	}
	mysqlCol := new(MysqlColumn)
	mysqlCol.SetName(name)
	mysqlCol.SetOrgName(name + "OrgName")
	mysqlCol.SetColumnType(defines.MYSQL_TYPE_INT24)
	mysqlCol.SetSchema(name + "Schema")
	mysqlCol.SetTable(name + "Table")
	mysqlCol.SetOrgTable(name + "Table")
	mysqlCol.SetCharset(uint16(Utf8mb4CollationID))
	mysqlCol.SetSigned(!unsigned)

	rs.AddColumn(mysqlCol)
	if unsigned {
		//[0,16777215]
		var cases = []uint32{0, 16777215, 4294967295}
		for _, v := range cases {
			var data = make([]interface{}, 1)
			data[0] = v
			rs.AddRow(data)
		}
	} else {
		//[-8388608,8388607]
		var cases = []int32{-2147483648, -8388608, 0, 8388607, 2147483647}
		for _, v := range cases {
			var data = make([]interface{}, 1)
			data[0] = v
			rs.AddRow(data)
		}
	}

	return rs
}

func makeMysqlYearResultSet(unsigned bool) *MysqlResultSet {
	var rs = &MysqlResultSet{}

	name := "Year"
	if unsigned {
		name = name + "Uint"
	} else {
		name = name + "Int"
	}
	mysqlCol := new(MysqlColumn)
	mysqlCol.SetName(name)
	mysqlCol.SetOrgName(name + "OrgName")
	mysqlCol.SetColumnType(defines.MYSQL_TYPE_YEAR)
	mysqlCol.SetSchema(name + "Schema")
	mysqlCol.SetTable(name + "Table")
	mysqlCol.SetOrgTable(name + "Table")
	mysqlCol.SetCharset(uint16(Utf8mb4CollationID))
	mysqlCol.SetSigned(!unsigned)

	rs.AddColumn(mysqlCol)
	if unsigned {
		var cases = []uint16{0, 1, 254, 255, 65535}
		for _, v := range cases {
			var data = make([]interface{}, 1)
			data[0] = v
			rs.AddRow(data)
		}
	} else {
		var cases = []int16{-32768, 0, 32767}
		for _, v := range cases {
			var data = make([]interface{}, 1)
			data[0] = v
			rs.AddRow(data)
		}
	}

	return rs
}

func makeMysqlVarcharResultSet() *MysqlResultSet {
	var rs = &MysqlResultSet{}

	name := "Varchar"

	mysqlCol := new(MysqlColumn)
	mysqlCol.SetName(name)
	mysqlCol.SetOrgName(name + "OrgName")
	mysqlCol.SetColumnType(defines.MYSQL_TYPE_VARCHAR)
	mysqlCol.SetSchema(name + "Schema")
	mysqlCol.SetTable(name + "Table")
	mysqlCol.SetOrgTable(name + "Table")
	mysqlCol.SetCharset(uint16(Utf8mb4CollationID))

	rs.AddColumn(mysqlCol)

	var cases = []string{"abc", "abcde", "", "x-", "xx"}
	for _, v := range cases {
		var data = make([]interface{}, 1)
		data[0] = []byte(v)
		rs.AddRow(data)
	}

	return rs
}

func makeMysqlVarStringResultSet() *MysqlResultSet {
	var rs = &MysqlResultSet{}

	name := "Varstring"

	mysqlCol := new(MysqlColumn)
	mysqlCol.SetName(name)
	mysqlCol.SetOrgName(name + "OrgName")
	mysqlCol.SetColumnType(defines.MYSQL_TYPE_VAR_STRING)
	mysqlCol.SetSchema(name + "Schema")
	mysqlCol.SetTable(name + "Table")
	mysqlCol.SetOrgTable(name + "Table")
	mysqlCol.SetCharset(uint16(Utf8mb4CollationID))

	rs.AddColumn(mysqlCol)

	var cases = []string{"abc", "abcde", "", "x-", "xx"}
	for _, v := range cases {
		var data = make([]interface{}, 1)
		data[0] = []byte(v)
		rs.AddRow(data)
	}

	return rs
}

func makeMysqlStringResultSet() *MysqlResultSet {
	var rs = &MysqlResultSet{}

	name := "String"

	mysqlCol := new(MysqlColumn)
	mysqlCol.SetName(name)
	mysqlCol.SetOrgName(name + "OrgName")
	mysqlCol.SetColumnType(defines.MYSQL_TYPE_STRING)
	mysqlCol.SetSchema(name + "Schema")
	mysqlCol.SetTable(name + "Table")
	mysqlCol.SetOrgTable(name + "Table")
	mysqlCol.SetCharset(uint16(Utf8mb4CollationID))

	rs.AddColumn(mysqlCol)

	var cases = []string{"abc", "abcde", "", "x-", "xx"}
	for _, v := range cases {
		var data = make([]interface{}, 1)
		data[0] = []byte(v)
		rs.AddRow(data)
	}

	return rs
}

func makeMysqlGeometryResultSet(t *testing.T) *MysqlResultSet {
	t.Helper()
	var rs = &MysqlResultSet{}

	name := "Geometry"

	mysqlCol := new(MysqlColumn)
	mysqlCol.SetName(name)
	mysqlCol.SetOrgName(name + "OrgName")
	require.NoError(t, setMysqlColumnTypeInfo(context.Background(), types.T_geometry.ToType(), mysqlCol))
	mysqlCol.SetSchema(name + "Schema")
	mysqlCol.SetTable(name + "Table")
	mysqlCol.SetOrgTable(name + "Table")

	rs.AddColumn(mysqlCol)

	var cases = []string{"POINT(1 1)", "POINT(2 2)", "LINESTRING(0 0,1 1)"}
	for _, v := range cases {
		var data = make([]interface{}, 1)
		data[0] = []byte(v)
		rs.AddRow(data)
	}

	return rs
}

func makeMysqlFloatResultSet() *MysqlResultSet {
	var rs = &MysqlResultSet{}

	name := "Float"

	mysqlCol := new(MysqlColumn)
	mysqlCol.SetName(name)
	mysqlCol.SetOrgName(name + "OrgName")
	mysqlCol.SetColumnType(defines.MYSQL_TYPE_FLOAT)
	mysqlCol.SetSchema(name + "Schema")
	mysqlCol.SetTable(name + "Table")
	mysqlCol.SetOrgTable(name + "Table")
	mysqlCol.SetCharset(uint16(Utf8mb4CollationID))

	rs.AddColumn(mysqlCol)

	var cases = []float32{math.MaxFloat32, math.SmallestNonzeroFloat32, -math.MaxFloat32, -math.SmallestNonzeroFloat32}
	for _, v := range cases {
		var data = make([]interface{}, 1)
		data[0] = v
		rs.AddRow(data)
	}

	return rs
}

func makeMysqlDoubleResultSet() *MysqlResultSet {
	var rs = &MysqlResultSet{}

	name := "Double"

	mysqlCol := new(MysqlColumn)
	mysqlCol.SetName(name)
	mysqlCol.SetOrgName(name + "OrgName")
	mysqlCol.SetColumnType(defines.MYSQL_TYPE_DOUBLE)
	mysqlCol.SetSchema(name + "Schema")
	mysqlCol.SetTable(name + "Table")
	mysqlCol.SetOrgTable(name + "Table")
	mysqlCol.SetCharset(uint16(Utf8mb4CollationID))

	rs.AddColumn(mysqlCol)

	var cases = []float64{math.MaxFloat64, math.SmallestNonzeroFloat64, -math.MaxFloat64, -math.SmallestNonzeroFloat64}
	for _, v := range cases {
		var data = make([]interface{}, 1)
		data[0] = v
		rs.AddRow(data)
	}

	return rs
}

func makeMysqlDateResultSet() *MysqlResultSet {
	var rs = &MysqlResultSet{}

	name := "Date"

	mysqlCol := new(MysqlColumn)
	mysqlCol.SetName(name)
	mysqlCol.SetOrgName(name + "OrgName")
	mysqlCol.SetColumnType(defines.MYSQL_TYPE_DATE)
	mysqlCol.SetSchema(name + "Schema")
	mysqlCol.SetTable(name + "Table")
	mysqlCol.SetOrgTable(name + "Table")
	mysqlCol.SetCharset(uint16(Utf8mb4CollationID))

	rs.AddColumn(mysqlCol)

	d1, _ := types.ParseDateCast("1997-01-01")
	d2, _ := types.ParseDateCast("2008-02-02")
	var cases = []types.Date{
		d1,
		d2,
	}
	for _, v := range cases {
		var data = make([]interface{}, 1)
		data[0] = v
		rs.AddRow(data)
	}

	return rs
}

func makeMysqlTimeResultSet() *MysqlResultSet {
	var rs = &MysqlResultSet{}

	name := "Time"

	mysqlCol := new(MysqlColumn)
	mysqlCol.SetName(name)
	mysqlCol.SetOrgName(name + "OrgName")
	mysqlCol.SetColumnType(defines.MYSQL_TYPE_TIME)
	mysqlCol.SetSchema(name + "Schema")
	mysqlCol.SetTable(name + "Table")
	mysqlCol.SetOrgTable(name + "Table")
	mysqlCol.SetCharset(uint16(Utf8mb4CollationID))

	rs.AddColumn(mysqlCol)

	t1, _ := types.ParseTime("110:21:15", 0)
	t2, _ := types.ParseTime("2018-04-28 10:21:15.123", 0)
	t3, _ := types.ParseTime("-112:12:12", 0)
	var cases = []types.Time{
		t1,
		t2,
		t3,
	}
	for _, v := range cases {
		var data = make([]interface{}, 1)
		data[0] = v
		rs.AddRow(data)
	}

	return rs
}

func makeMysqlTimeResultSet2() *MysqlResultSet {
	var rs = &MysqlResultSet{}

	name := "Time"

	mysqlCol := new(MysqlColumn)
	mysqlCol.SetName(name)
	mysqlCol.SetOrgName(name + "OrgName")
	mysqlCol.SetColumnType(defines.MYSQL_TYPE_TIME)
	mysqlCol.SetSchema(name + "Schema")
	mysqlCol.SetTable(name + "Table")
	mysqlCol.SetOrgTable(name + "Table")
	mysqlCol.SetCharset(uint16(Utf8mb4CollationID))
	mysqlCol.SetLength(6)
	rs.AddColumn(mysqlCol)

	t1, _ := types.ParseTime("110:21:15", 6)
	t2, _ := types.ParseTime("10:21:15.123", 6)
	t3, _ := types.ParseTime("-112:12:12", 6)
	var cases = []types.Time{
		t1,
		t2,
		t3,
	}
	for _, v := range cases {
		var data = make([]interface{}, 1)
		data[0] = v
		rs.AddRow(data)
	}

	return rs
}

func makeMysqlDatetimeResultSet() *MysqlResultSet {
	var rs = &MysqlResultSet{}

	name := "Datetime"

	mysqlCol := new(MysqlColumn)
	mysqlCol.SetName(name)
	mysqlCol.SetOrgName(name + "OrgName")
	mysqlCol.SetColumnType(defines.MYSQL_TYPE_DATETIME)
	mysqlCol.SetSchema(name + "Schema")
	mysqlCol.SetTable(name + "Table")
	mysqlCol.SetOrgTable(name + "Table")
	mysqlCol.SetCharset(uint16(Utf8mb4CollationID))

	rs.AddColumn(mysqlCol)

	d1, _ := types.ParseDatetime("2018-04-28 10:21:15", 0)
	d2, _ := types.ParseDatetime("2018-04-28 10:21:15.123", 0)
	d3, _ := types.ParseDatetime("2015-03-03 12:12:12", 0)
	var cases = []types.Datetime{
		d1,
		d2,
		d3,
	}
	for _, v := range cases {
		var data = make([]interface{}, 1)
		data[0] = v
		rs.AddRow(data)
	}

	return rs
}

func makeMysqlDatetimeResultSet2() *MysqlResultSet {
	var rs = &MysqlResultSet{}

	name := "Datetime"

	mysqlCol := new(MysqlColumn)
	mysqlCol.SetName(name)
	mysqlCol.SetOrgName(name + "OrgName")
	mysqlCol.SetColumnType(defines.MYSQL_TYPE_VAR_STRING)
	mysqlCol.SetSchema(name + "Schema")
	mysqlCol.SetTable(name + "Table")
	mysqlCol.SetOrgTable(name + "Table")
	mysqlCol.SetCharset(uint16(Utf8mb4CollationID))

	rs.AddColumn(mysqlCol)

	d1, _ := types.ParseDatetime("2018-04-28 10:21:15", 0)
	d2, _ := types.ParseDatetime("2018-04-28 10:21:15.123", 0)
	d3, _ := types.ParseDatetime("2015-03-03 12:12:12", 0)
	var cases = []types.Datetime{
		d1,
		d2,
		d3,
	}
	for _, v := range cases {
		var data = make([]interface{}, 1)
		data[0] = v
		rs.AddRow(data)
	}

	return rs
}

func makeMysqlDatetimeResultSet3() *MysqlResultSet {
	var rs = &MysqlResultSet{}

	name := "Datetime"

	mysqlCol := new(MysqlColumn)
	mysqlCol.SetName(name)
	mysqlCol.SetOrgName(name + "OrgName")
	mysqlCol.SetColumnType(defines.MYSQL_TYPE_DATETIME)
	mysqlCol.SetSchema(name + "Schema")
	mysqlCol.SetTable(name + "Table")
	mysqlCol.SetOrgTable(name + "Table")
	mysqlCol.SetCharset(uint16(Utf8mb4CollationID))
	mysqlCol.SetLength(6)
	rs.AddColumn(mysqlCol)

	d1, _ := types.ParseDatetime("2018-04-28 10:21:15", 6)
	d2, _ := types.ParseDatetime("2018-04-28 10:21:15.123", 6)
	d3, _ := types.ParseDatetime("2015-03-03 12:12:12", 6)
	var cases = []types.Datetime{
		d1,
		d2,
		d3,
	}
	for _, v := range cases {
		var data = make([]interface{}, 1)
		data[0] = v
		rs.AddRow(data)
	}

	return rs
}

func makeMysqlTimestampResultSet() *MysqlResultSet {
	var rs = &MysqlResultSet{}

	name := "timestamp"

	mysqlCol := new(MysqlColumn)
	mysqlCol.SetName(name)
	mysqlCol.SetOrgName(name + "OrgName")
	mysqlCol.SetColumnType(defines.MYSQL_TYPE_TIMESTAMP)
	mysqlCol.SetSchema(name + "Schema")
	mysqlCol.SetTable(name + "Table")
	mysqlCol.SetOrgTable(name + "Table")
	mysqlCol.SetCharset(uint16(Utf8mb4CollationID))

	rs.AddColumn(mysqlCol)

	d1, _ := types.ParseTimestamp(time.UTC, "2012-01-01 11:11:11", 6)
	d2, _ := types.ParseTimestamp(time.UTC, "2012-01-01 11:11:11", 6)
	d3, _ := types.ParseTimestamp(time.UTC, "2012-01-01 11:11:11", 6)
	var cases = []types.Timestamp{
		d1,
		d2,
		d3,
	}
	for _, v := range cases {
		var data = make([]interface{}, 1)
		data[0] = v
		rs.AddRow(data)
	}

	return rs
}

func make9ColumnsResultSet() *MysqlResultSet {
	var rs = &MysqlResultSet{}

	var columnTypes = []defines.MysqlType{
		defines.MYSQL_TYPE_TINY,
		defines.MYSQL_TYPE_SHORT,
		defines.MYSQL_TYPE_LONG,
		defines.MYSQL_TYPE_LONGLONG,
		defines.MYSQL_TYPE_VARCHAR,
		defines.MYSQL_TYPE_FLOAT,
		defines.MYSQL_TYPE_DATE,
		defines.MYSQL_TYPE_TIME,
		defines.MYSQL_TYPE_DATETIME,
		defines.MYSQL_TYPE_DOUBLE,
	}

	var names = []string{
		"Tiny",
		"Short",
		"Long",
		"Longlong",
		"Varchar",
		"Float",
		"Date",
		"Time",
		"Datetime",
		"Double",
	}

	d1, _ := types.ParseDateCast("1997-01-01")
	d2, _ := types.ParseDateCast("2008-02-02")

	dt1, _ := types.ParseDatetime("2018-04-28 10:21:15", 0)
	dt2, _ := types.ParseDatetime("2018-04-28 10:21:15.123", 0)
	dt3, _ := types.ParseDatetime("2015-03-03 12:12:12", 0)

	t1, _ := types.ParseTime("2018-04-28 10:21:15", 0)
	t2, _ := types.ParseTime("2018-04-28 10:21:15.123", 0)
	t3, _ := types.ParseTime("2015-03-03 12:12:12", 0)

	var cases = [][]interface{}{
		{int8(-128), int16(-32768), int32(-2147483648), int64(-9223372036854775808), []byte("abc"), float32(math.MaxFloat32), d1, t1, dt1, float64(0.01)},
		{int8(-127), int16(0), int32(0), int64(0), []byte("abcde"), float32(math.SmallestNonzeroFloat32), d2, t2, dt2, float64(0.01)},
		{int8(127), int16(32767), int32(2147483647), int64(9223372036854775807), []byte(""), float32(-math.MaxFloat32), d1, t3, dt3, float64(0.01)},
		{int8(126), int16(32766), int32(2147483646), int64(9223372036854775806), []byte("x-"), float32(-math.SmallestNonzeroFloat32), d2, t1, dt1, float64(0.01)},
	}

	for i, ct := range columnTypes {
		name := names[i]
		mysqlCol := new(MysqlColumn)
		mysqlCol.SetName(name)
		mysqlCol.SetOrgName(name + "OrgName")
		mysqlCol.SetColumnType(ct)
		mysqlCol.SetSchema(name + "Schema")
		mysqlCol.SetTable(name + "Table")
		mysqlCol.SetOrgTable(name + "Table")
		mysqlCol.SetCharset(uint16(Utf8mb4CollationID))

		rs.AddColumn(mysqlCol)
	}

	for _, v := range cases {
		rs.AddRow(v)
	}

	return rs
}

func makeMoreThan16MBResultSet() *MysqlResultSet {
	var rs = &MysqlResultSet{}

	var columnTypes = []defines.MysqlType{
		defines.MYSQL_TYPE_LONGLONG,
		defines.MYSQL_TYPE_DOUBLE,
		defines.MYSQL_TYPE_VARCHAR,
	}

	var names = []string{
		"Longlong",
		"Double",
		"Varchar",
	}

	var rowCase = []interface{}{int64(9223372036854775807), math.MaxFloat64, []byte("aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa")}

	for i, ct := range columnTypes {
		name := names[i]
		mysqlCol := new(MysqlColumn)
		mysqlCol.SetName(name)
		mysqlCol.SetOrgName(name + "OrgName")
		mysqlCol.SetColumnType(ct)
		mysqlCol.SetSchema(name + "Schema")
		mysqlCol.SetTable(name + "Table")
		mysqlCol.SetOrgTable(name + "Table")
		mysqlCol.SetCharset(uint16(Utf8mb4CollationID))

		rs.AddColumn(mysqlCol)
	}

	//the size of the total result set will be more than 16MB
	for i := 0; i < 40000; i++ {
		rs.AddRow(rowCase)
	}

	return rs
}

func make16MBRowResultSet() *MysqlResultSet {
	var rs = &MysqlResultSet{}

	name := "Varstring"

	mysqlCol := new(MysqlColumn)
	mysqlCol.SetName(name)
	mysqlCol.SetOrgName(name + "OrgName")
	mysqlCol.SetColumnType(defines.MYSQL_TYPE_VAR_STRING)
	mysqlCol.SetSchema(name + "Schema")
	mysqlCol.SetTable(name + "Table")
	mysqlCol.SetOrgTable(name + "Table")
	mysqlCol.SetCharset(uint16(Utf8mb4CollationID))

	rs.AddColumn(mysqlCol)

	/*
		How to test the max size of the data in one packet that the client can received ?
		Environment: Mysql Version 8.0.23
		1. shell: mysql --help | grep allowed-packet
			something like:
			"
			  --max-allowed-packet=#
			max-allowed-packet                16777216
			"
			so, we get:
				max-allowed-packet means : The maximum packet length to send to or receive from server.
				default value : 16777216 (16MB)
		2. shell execution: mysql -uroot -e "select repeat('a',16*1024*1024-4);" > 16MB-mysql.txt
			we get: ERROR 2020 (HY000) at line 1: Got packet bigger than 'max_allowed_packet' bytes
		3. shell execution: mysql -uroot -e "select repeat('a',16*1024*1024-5);" > 16MB-mysql.txt
			execution succeeded
		4. so, the max size of the data in one packet is (max-allowed-packet - 5).
		5. To change max-allowed-packet.
			shell execution: mysql max-allowed-packet=xxxxx ....
	*/

	//test in shell : mysql -h 127.0.0.1 -P 6001 -udump -p111 -e "16mbrow" > 16mbrow.txt
	//max data size : 16 * 1024 * 1024 - 5
	var stuff = make([]byte, 16*1024*1024-5)
	for i := range stuff {
		stuff[i] = 'a'
	}

	var rowCase = []interface{}{stuff}
	for i := 0; i < 1; i++ {
		rs.AddRow(rowCase)
	}

	return rs
}

func TestMysqlResultSet(t *testing.T) {
	//client connection method: mysql -h 127.0.0.1 -P 6001 --default-auth=mysql_native_password -uroot -p
	//client connect
	//ion method: mysql -h 127.0.0.1 -P 6001 -udump -p

	clientConn, serverConn := net.Pipe()
	defer serverConn.Close()
	defer clientConn.Close()
	registerConn(clientConn)

	ctrl := gomock.NewController(t)
	defer ctrl.Finish()
	var db *sql.DB

	var err error

	//before anything using the configuration
	eng := mock_frontend.NewMockEngine(ctrl)
	eng.EXPECT().New(gomock.Any(), gomock.Any()).Return(nil).AnyTimes()
	eng.EXPECT().Hints().Return(engine.Hints{CommitOrRollbackTimeout: time.Second * 10}).AnyTimes()

	txnClient := mock_frontend.NewMockTxnClient(ctrl)
	txnClient.EXPECT().New(gomock.Any(), gomock.Any(), gomock.Any()).DoAndReturn(func(ctx context.Context, commitTS any, options ...any) (client.TxnOperator, error) {
		wp := newTestWorkspace()
		txnOp := mock_frontend.NewMockTxnOperator(ctrl)
		txnOp.EXPECT().Txn().Return(txn.TxnMeta{}).AnyTimes()
		txnOp.EXPECT().GetWorkspace().Return(wp).AnyTimes()
		txnOp.EXPECT().Commit(gomock.Any()).Return(nil).AnyTimes()
		txnOp.EXPECT().Rollback(gomock.Any()).Return(nil).AnyTimes()
		txnOp.EXPECT().SetFootPrints(gomock.Any(), gomock.Any()).Return().AnyTimes()
		txnOp.EXPECT().Status().Return(txn.TxnStatus_Active).AnyTimes()
		txnOp.EXPECT().TryEnterRunSqlWithTokenAndSQL(gomock.Any(), gomock.Any()).Return(uint64(1), nil).AnyTimes()
		txnOp.EXPECT().ExitRunSqlWithToken(gomock.Any()).Return().AnyTimes()
		return txnOp, nil
	}).AnyTimes()
	pu, err := getParameterUnit("test/system_vars_config.toml", eng, txnClient)
	require.NoError(t, err)
	pu.SV.SkipCheckUser = true
	pu.SV.KillRountinesInterval = 0
	setPu("", pu)
	setSessionAlloc("", NewLeakCheckAllocator())

	noResultSet := make(map[string]bool)
	resultSet := make(map[string]*result)

	type kase struct {
		sql string
		mrs *MysqlResultSet
	}

	kases1 := []kase{
		{
			sql: "select tiny",
			mrs: makeMysqlTinyIntResultSet(false),
		},
		{
			sql: "select tinyu",
			mrs: makeMysqlTinyIntResultSet(true),
		},
		{
			sql: "select short",
			mrs: makeMysqlShortResultSet(false),
		},
		{
			sql: "select shortu",
			mrs: makeMysqlShortResultSet(true),
		},
		{
			sql: "select long",
			mrs: makeMysqlLongResultSet(false),
		},
		{
			sql: "select longu",
			mrs: makeMysqlLongResultSet(true),
		},
		{
			sql: "select longlong",
			mrs: makeMysqlLongLongResultSet(false),
		},
		{
			sql: "select longlongu",
			mrs: makeMysqlLongLongResultSet(true),
		},
		{
			sql: "select int24",
			mrs: makeMysqlInt24ResultSet(false),
		},
		{
			sql: "select int24u",
			mrs: makeMysqlInt24ResultSet(true),
		},

		{
			sql: "select varchar",
			mrs: makeMysqlVarcharResultSet(),
		},
		{
			sql: "select varstring",
			mrs: makeMysqlVarStringResultSet(),
		},
		{
			sql: "select string",
			mrs: makeMysqlStringResultSet(),
		},
		{
			sql: "select geometry",
			mrs: makeMysqlGeometryResultSet(t),
		},
		{
			sql: "select date",
			mrs: makeMysqlDateResultSet(),
		},
		{
			sql: "select time",
			mrs: makeMysqlTimeResultSet(),
		},
		{
			sql: "select datetime",
			mrs: makeMysqlDatetimeResultSet(),
		},
		{
			sql: "select 16mbrow",
			mrs: make16MBRowResultSet(),
		},
	}

	appendKases := func(kess []kase) {
		for _, ks := range kess {
			resultSet[ks.sql] = &result{
				gen: func(ses *Session) *MysqlResultSet {
					return ks.mrs
				},
			}
		}
	}

	kases2 := []kase{
		{
			sql: "select year",
			mrs: makeMysqlYearResultSet(false),
		},
		{
			sql: "select yearu",
			mrs: makeMysqlYearResultSet(true),
		},
		{
			sql: "select float",
			mrs: makeMysqlFloatResultSet(),
		},
		{
			sql: "select double",
			mrs: makeMysqlDoubleResultSet(),
		},
		{
			sql: "select 9columns",
			mrs: make9ColumnsResultSet(),
		},
		{
			sql: "select 16mb",
			mrs: makeMoreThan16MBResultSet(),
		},
	}

	appendKases(kases1)
	appendKases(kases2)

	kases := make([]kase, 0, len(kases1)+len(kases2))
	kases = append(kases, kases1...)
	kases = append(kases, kases2...)

	var wrapperStubFunc = func(execCtx *ExecCtx, db string, user string, eng engine.Engine, proc *process.Process, ses *Session) ([]ComputationWrapper, error) {
		var cw []ComputationWrapper = nil
		var stmts []tree.Statement = nil
		var cmdFieldStmt *InternalCmdFieldList
		var err error
		if isCmdFieldListSql(execCtx.input.getSql()) {
			cmdFieldStmt, err = parseCmdFieldList(execCtx.reqCtx, execCtx.input.getSql())
			if err != nil {
				return nil, err
			}
			stmts = append(stmts, cmdFieldStmt)
		} else {
			stmts, err = parsers.Parse(execCtx.reqCtx, dialect.MYSQL, execCtx.input.getSql(), 1)
			if err != nil {
				return nil, err
			}
		}

		for _, stmt := range stmts {
			cw = append(cw, newMockWrapper(ctrl, ses, resultSet, noResultSet, execCtx.input.getSql(), stmt, proc))
		}
		return cw, nil
	}

	bhStub := gostub.Stub(&GetComputationWrapper, wrapperStubFunc)
	defer bhStub.Reset()

	ctx := context.WithValue(context.TODO(), config.ParameterUnitKey, pu)
	// A mock autoincrcache manager.
	acim := &defines.AutoIncrCacheManager{}
	setAicm("", acim)
	temp, _ := NewRoutineManager(ctx, "")
	setRtMgr("", temp)

	wg := sync.WaitGroup{}
	wg.Add(1)
	mo := createInnerServer()

	//running server
	go func() {
		defer wg.Done()
		mo.handleConn(ctx, serverConn)
	}()

	require.Eventually(t, func() bool {
		var openErr error
		db, openErr = openDbConn(t, 6001)
		return openErr == nil
	}, time.Second, 10*time.Millisecond)
	require.NotNil(t, db)
	stubEmptyRewriteRuleCache(t)

	for _, ks := range kases {
		do_query_resp_resultset(t, db, false, false, ks.sql, ks.mrs)
	}

	time.Sleep(time.Millisecond * 10)

	closeDbConn(t, db)
	serverConn.Close()
	clientConn.Close()
	wg.Wait()
}

func openDbConn(t *testing.T, port int) (db *sql.DB, err error) {
	dsn := fmt.Sprintf("dump:111@custom(127.0.0.1:%d)/?readTimeout=30s&timeout=30s&writeTimeout=30s", port)
	for i := 0; i < 3; i++ {
		db, err = tryConn(dsn)
		if err != nil {
			time.Sleep(20 * time.Millisecond)
			continue
		}
		break
	}
	return db, err
}

func tryConn(dsn string) (*sql.DB, error) {
	db, err := sql.Open("mysql", dsn)
	if err != nil {
		return nil, err
	} else {
		db.SetConnMaxLifetime(time.Minute * 3)
		db.SetMaxOpenConns(1)
		db.SetMaxIdleConns(1)

		//ping opens the connection
		err = db.Ping()
		if err != nil {
			return nil, err
		}
	}
	return db, err
}

func closeDbConn(t *testing.T, db *sql.DB) {
	err := db.Close()
	assert.NoError(t, err)
}

func do_query_resp_resultset(t *testing.T, db *sql.DB, wantErr bool, skipResultsetCheck bool, query string, mrs *MysqlResultSet) {
	logutil.Infof("query: %v", query)
	rows, err := db.Query(query)
	if wantErr {
		require.Error(t, err)
		require.True(t, rows == nil)
		return
	}
	require.NoError(t, err)
	defer func() {
		err = rows.Close()
		require.NoError(t, err)
		err = rows.Err()
		require.NoError(t, err)
	}()

	//column check
	columns, err := rows.Columns()
	require.NoError(t, err)
	require.True(t, len(columns) == len(mrs.Columns))

	values := make([][]byte, len(columns))

	// rows.Scan wants '[]interface{}' as an argument, so we must copy the
	// references into such a slice
	// See http://code.google.com/p/go-wiki/wiki/InterfaceSlice for details
	scanArgs := make([]interface{}, len(columns))
	for i := uint64(0); i < mrs.GetColumnCount(); i++ {
		scanArgs[i] = &values[i]
	}

	rowIdx := uint64(0)
	for rows.Next() {
		err = rows.Scan(scanArgs...)
		require.NoError(t, err)

		if !skipResultsetCheck {
			for i := uint64(0); i < mrs.GetColumnCount(); i++ {
				arg := scanArgs[i]
				val := *(arg.(*[]byte))

				column, err := mrs.GetColumn(context.TODO(), i)
				require.NoError(t, err)

				col, ok := column.(*MysqlColumn)
				require.True(t, ok)

				isNUll, err := mrs.ColumnIsNull(context.TODO(), rowIdx, i)
				require.NoError(t, err)

				if isNUll {
					require.True(t, val == nil)
				} else {
					var data []byte = nil
					switch col.ColumnType() {
					case defines.MYSQL_TYPE_TINY, defines.MYSQL_TYPE_SHORT, defines.MYSQL_TYPE_INT24, defines.MYSQL_TYPE_LONG, defines.MYSQL_TYPE_YEAR:
						value, err := mrs.GetInt64(context.TODO(), rowIdx, i)
						require.NoError(t, err)
						if col.ColumnType() == defines.MYSQL_TYPE_YEAR {
							if value == 0 {
								data = append(data, []byte("0")...)
							} else {
								data = strconv.AppendInt(data, value, 10)
							}
						} else {
							data = strconv.AppendInt(data, value, 10)
						}

					case defines.MYSQL_TYPE_LONGLONG:
						if uint32(col.Flag())&defines.UNSIGNED_FLAG != 0 {
							value, err := mrs.GetUint64(context.TODO(), rowIdx, i)
							require.NoError(t, err)
							data = strconv.AppendUint(data, value, 10)
						} else {
							value, err := mrs.GetInt64(context.TODO(), rowIdx, i)
							require.NoError(t, err)
							data = strconv.AppendInt(data, value, 10)
						}
					case defines.MYSQL_TYPE_VARCHAR, defines.MYSQL_TYPE_VAR_STRING, defines.MYSQL_TYPE_STRING:
						value, err := mrs.GetString(context.TODO(), rowIdx, i)
						require.NoError(t, err)
						data = []byte(value)
					case defines.MYSQL_TYPE_FLOAT:
						value, err := mrs.GetFloat64(context.TODO(), rowIdx, i)
						require.NoError(t, err)
						data = strconv.AppendFloat(data, value, 'g', -1, 32)
					case defines.MYSQL_TYPE_DOUBLE:
						value, err := mrs.GetFloat64(context.TODO(), rowIdx, i)
						require.NoError(t, err)
						data = strconv.AppendFloat(data, value, 'g', -1, 64)
					case defines.MYSQL_TYPE_GEOMETRY:
						text, err := mrs.GetString(context.TODO(), rowIdx, i)
						require.NoError(t, err)
						golden := map[string]string{
							"POINT(1 1)":          "000000000101000000000000000000f03f000000000000f03f",
							"POINT(2 2)":          "00000000010100000000000000000000400000000000000040",
							"LINESTRING(0 0,1 1)": "0000000001020000000200000000000000000000000000000000000000000000000000f03f000000000000f03f",
						}
						encoded, ok := golden[text]
						require.True(t, ok, text)
						data, err = hex.DecodeString(encoded)
						require.NoError(t, err)
					case defines.MYSQL_TYPE_DATE:
						value, err := mrs.GetValue(context.TODO(), rowIdx, i)
						require.NoError(t, err)
						x := value.(types.Date).String()
						data = []byte(x)
					case defines.MYSQL_TYPE_TIME:
						value, err := mrs.GetValue(context.TODO(), rowIdx, i)
						require.NoError(t, err)
						x := value.(types.Time).String()
						data = []byte(x)
					case defines.MYSQL_TYPE_DATETIME:
						value, err := mrs.GetValue(context.TODO(), rowIdx, i)
						require.NoError(t, err)
						x := value.(types.Datetime).String()
						data = []byte(x)
					default:
						require.NoError(t, moerr.NewInternalErrorf(context.TODO(), "unsupported type %v", col.ColumnType()))
					}
					//check
					ret := reflect.DeepEqual(data, val)
					if !ret {
						fmt.Println(i)
						fmt.Println("want", data)
						fmt.Println("get", val)
					}
					require.True(t, ret)
				}
			}
		}

		rowIdx++
	}

	require.True(t, rowIdx == mrs.GetRowCount())

}

func writeExceptResult(clientConn net.Conn, packets []*Packet) {
	for _, packet := range packets {
		header := make([]byte, HeaderLengthOfTheProtocol)
		binary.LittleEndian.PutUint32(header, uint32(len(packet.Payload)))
		header[3] = uint8(packet.SequenceID)
		_, err := clientConn.Write(header)
		if err != nil {
			return
		}
		_, err = clientConn.Write(packet.Payload)
		if err != nil {
			return
		}
	}
}

func Test_writePackets(t *testing.T) {
	convey.Convey("writepackets 16MB succ", t, func() {
		sv, err := getSystemVariables("test/system_vars_config.toml")
		if err != nil {
			t.Error(err)
		}

		pu := config.NewParameterUnit(sv, nil, nil, nil)
		pu.SV.SkipCheckUser = true
		pu.SV.KillRountinesInterval = 0
		setPu("", pu)
		ioses, err := NewIOSession(&testConn{}, pu, "")
		if err != nil {
			panic(err)
		}
		proto := NewMysqlClientProtocol("", 0, ioses, 1024, sv)
		err = proto.writePackets(make([]byte, MaxPayloadSize))
		convey.So(err, convey.ShouldBeNil)
	})
}

func Test_beginPacket(t *testing.T) {
	convey.Convey("openpacket succ", t, func() {
		sv, err := getSystemVariables("test/system_vars_config.toml")
		if err != nil {
			t.Error(err)
		}
		pu := config.NewParameterUnit(sv, nil, nil, nil)
		pu.SV.SkipCheckUser = true
		pu.SV.KillRountinesInterval = 0
		setPu("", pu)
		allocator := NewLeakCheckAllocator()
		t.Cleanup(func() { require.True(t, allocator.CheckBalance()) })
		ioses, err := NewIOSessionWithOptions(&testConn{}, pu, "", WithIOSessionAllocator(allocator))
		require.NoError(t, err)
		defer func() { require.NoError(t, ioses.Close()) }()
		proto := NewMysqlClientProtocol("", 0, ioses, 1024, sv)
		defer proto.Close()

		proto.beginPacket()
		convey.So(err, convey.ShouldBeNil)
		headLen := proto.tcpConn.bufferLength
		convey.So(headLen, convey.ShouldEqual, HeaderLengthOfTheProtocol)
	})

	convey.Convey("fillpacket succ", t, func() {
		sv, err := getSystemVariables("test/system_vars_config.toml")
		if err != nil {
			t.Error(err)
		}
		pu := config.NewParameterUnit(sv, nil, nil, nil)
		pu.SV.SkipCheckUser = true
		pu.SV.KillRountinesInterval = 0
		setPu("", pu)
		allocator := NewLeakCheckAllocator()
		t.Cleanup(func() { require.True(t, allocator.CheckBalance()) })
		ioses, err := NewIOSessionWithOptions(&testConn{}, pu, "", WithIOSessionAllocator(allocator))
		require.NoError(t, err)
		defer func() { require.NoError(t, ioses.Close()) }()
		proto := NewMysqlClientProtocol("", 0, ioses, 1024, pu.SV)
		defer proto.Close()
		// fill proto.ses
		ses := NewSession(context.TODO(), "", proto, nil)
		defer ses.Close()
		proto.ses = ses

		err = proto.append(make([]byte, MaxPayloadSize)...)
		convey.So(err, convey.ShouldBeNil)

		err = proto.finishedPacket()
		convey.So(err, convey.ShouldBeNil)

		proto.append(make([]byte, 1024)...)
	})

	convey.Convey("closepacket falied.", t, func() {
		sv, err := getSystemVariables("test/system_vars_config.toml")
		if err != nil {
			t.Error(err)
		}
		pu := config.NewParameterUnit(sv, nil, nil, nil)
		pu.SV.SkipCheckUser = true
		pu.SV.KillRountinesInterval = 0
		setPu("", pu)
		allocator := NewLeakCheckAllocator()
		t.Cleanup(func() { require.True(t, allocator.CheckBalance()) })
		ioses, err := NewIOSessionWithOptions(&testConn{}, pu, "", WithIOSessionAllocator(allocator))
		require.NoError(t, err)
		defer func() { require.NoError(t, ioses.Close()) }()
		proto := NewMysqlClientProtocol("", 0, ioses, 1024, pu.SV)
		defer proto.Close()
		// fill proto.ses
		ses := NewSession(context.TODO(), "", proto, nil)
		defer ses.Close()
		proto.ses = ses

		proto.beginPacket()
		convey.So(err, convey.ShouldBeNil)

		proto.tcpConn.bufferLength = -1
		err = proto.finishedPacket()
		convey.So(err, convey.ShouldBeError)
	})

	convey.Convey("append -- data checks", t, func() {
		sv, err := getSystemVariables("test/system_vars_config.toml")
		if err != nil {
			t.Error(err)
		}
		pu := config.NewParameterUnit(sv, nil, nil, nil)
		pu.SV.SkipCheckUser = true
		pu.SV.KillRountinesInterval = 0
		setPu("", pu)
		allocator := NewLeakCheckAllocator()
		t.Cleanup(func() { require.True(t, allocator.CheckBalance()) })
		ioses, err := NewIOSessionWithOptions(&testConn{}, pu, "", WithIOSessionAllocator(allocator))
		require.NoError(t, err)
		defer func() { require.NoError(t, ioses.Close()) }()
		proto := NewMysqlClientProtocol("", 0, ioses, 1024, sv)
		defer proto.Close()

		proto.tcpConn.maxBytesToFlush = 1024 * 1024 * 1024

		type kase struct {
			size int
			len  int
			seq  byte
		}

		kases := []kase{
			{
				size: 4,
				len:  HeaderLengthOfTheProtocol + 4,
			},
			{
				size: 1 * int(MaxPayloadSize),
				len:  HeaderLengthOfTheProtocol + int(MaxPayloadSize) + HeaderLengthOfTheProtocol,
			},
			{
				size: 2 * int(MaxPayloadSize),
				len:  HeaderLengthOfTheProtocol + int(MaxPayloadSize) + HeaderLengthOfTheProtocol + int(MaxPayloadSize) + HeaderLengthOfTheProtocol,
			},
			{
				size: 3 * int(MaxPayloadSize),
				len: HeaderLengthOfTheProtocol + int(MaxPayloadSize) +
					HeaderLengthOfTheProtocol + int(MaxPayloadSize) +
					HeaderLengthOfTheProtocol + int(MaxPayloadSize) +
					HeaderLengthOfTheProtocol,
			},
			{
				size: 4 * int(MaxPayloadSize),
				seq:  254, // Multiple packets cross the one-byte sequence boundary.
				len: HeaderLengthOfTheProtocol + int(MaxPayloadSize) +
					HeaderLengthOfTheProtocol + int(MaxPayloadSize) +
					HeaderLengthOfTheProtocol + int(MaxPayloadSize) +
					HeaderLengthOfTheProtocol + int(MaxPayloadSize) +
					HeaderLengthOfTheProtocol,
			},
		}

		payloadWindow := make([]byte, 64<<10)
		for _, c := range kases {
			data := make([]byte, c.size)
			if c.size == 4 {
				copy(data, []byte{1, 2, 3, 4})
			} else {
				// Distinguish payload positions around every packet boundary.
				for offset := 0; offset < len(data); offset += int(MaxPayloadSize) {
					data[offset] = byte(offset/int(MaxPayloadSize) + 1)
					data[min(offset+int(MaxPayloadSize), len(data))-1] = 0xa5
				}
			}
			proto.SetSequenceID(c.seq)
			require.NoError(t, proto.beginPacket())
			require.NoError(t, proto.append(data...))
			require.NoError(t, proto.finishedPacket())
			require.Equal(t, c.len, proto.tcpConn.bufferLength)

			// Read the real wire buffers without copying the entire expected packet.
			wire := net.Buffers{proto.tcpConn.fixBuf.AvailableData()}
			for node := proto.tcpConn.dynamicWrBuf.Front(); node != nil; node = node.Next() {
				wire = append(wire, node.Value.(*MemBlock).AvailableData())
			}
			payloadOffset := 0
			for packet := 0; packet <= len(data)/int(MaxPayloadSize); packet++ {
				var header [HeaderLengthOfTheProtocol]byte
				_, err := io.ReadFull(&wire, header[:])
				require.NoError(t, err)
				length := int(binary.LittleEndian.Uint32(header[:]) & 0xffffff)
				wantLength := min(int(MaxPayloadSize), len(data)-payloadOffset)
				require.Equal(t, wantLength, length)
				require.Equal(t, c.seq+byte(packet), header[3])
				for remaining := length; remaining > 0; {
					n := min(remaining, len(payloadWindow))
					_, err := io.ReadFull(&wire, payloadWindow[:n])
					require.NoError(t, err)
					require.True(t, bytes.Equal(data[payloadOffset:payloadOffset+n], payloadWindow[:n]),
						"packet %d payload offset %d", packet, payloadOffset)
					payloadOffset += n
					remaining -= n
				}
			}
			var extra [1]byte
			_, err = wire.Read(extra[:])
			require.ErrorIs(t, err, io.EOF)
			require.NoError(t, proto.flush())
		}
	})

}

type prepareColumnDefinition struct {
	name     string
	charset  uint16
	length   uint32
	typ      defines.MysqlType
	flags    uint16
	decimals uint8
}

type prepareResponseCaptureConn struct {
	testConn
	writes []byte
}

func (c *prepareResponseCaptureConn) Write(data []byte) (int, error) {
	c.writes = append(c.writes, data...)
	return len(data), nil
}

func splitProtocolPackets(t *testing.T, data []byte) [][]byte {
	t.Helper()
	const mysqlPacketHeaderSize = 4
	var packets [][]byte
	for pos := 0; pos < len(data); {
		if len(data)-pos < mysqlPacketHeaderSize {
			t.Fatalf("truncated packet header at %d: %x", pos, data)
		}
		payloadLen := int(data[pos]) | int(data[pos+1])<<8 | int(data[pos+2])<<16
		end := pos + mysqlPacketHeaderSize + payloadLen
		if end > len(data) {
			t.Fatalf("truncated packet payload at %d: length=%d data=%x", pos, payloadLen, data)
		}
		packets = append(packets, data[pos+mysqlPacketHeaderSize:end])
		pos = end
	}
	return packets
}

func readPrepareLenEncString(t *testing.T, data []byte, pos *int) string {
	t.Helper()
	if *pos >= len(data) {
		t.Fatalf("missing length-encoded string at %d: %x", *pos, data)
	}
	length := int(data[*pos])
	*pos++
	if *pos+length > len(data) {
		t.Fatalf("truncated length-encoded string at %d: length=%d data=%x", *pos, length, data)
	}
	value := string(data[*pos : *pos+length])
	*pos += length
	return value
}

func parsePrepareColumnDefinition(t *testing.T, payload []byte) prepareColumnDefinition {
	t.Helper()
	pos := 0
	require.Equal(t, "def", readPrepareLenEncString(t, payload, &pos))
	for range 3 {
		_ = readPrepareLenEncString(t, payload, &pos)
	}
	name := readPrepareLenEncString(t, payload, &pos)
	_ = readPrepareLenEncString(t, payload, &pos)
	if pos >= len(payload) {
		t.Fatalf("missing fixed column definition fields at %d: %x", pos, payload)
	}
	require.Equal(t, byte(0x0c), payload[pos])
	pos++
	if pos+12 > len(payload) {
		t.Fatalf("truncated fixed column definition fields at %d: %x", pos, payload)
	}
	definition := prepareColumnDefinition{
		name:     name,
		charset:  binary.LittleEndian.Uint16(payload[pos:]),
		length:   binary.LittleEndian.Uint32(payload[pos+2:]),
		typ:      defines.MysqlType(payload[pos+6]),
		flags:    binary.LittleEndian.Uint16(payload[pos+7:]),
		decimals: payload[pos+9],
	}
	require.Equal(t, []byte{0, 0}, payload[pos+10:pos+12])
	require.Equal(t, pos+12, len(payload))
	return definition
}

func TestSendPrepareResponse(t *testing.T) {
	ctx := context.TODO()
	setSessionAlloc("", NewLeakCheckAllocator())
	t.Run("send Prepare response succ", func(t *testing.T) {
		sv, err := getSystemVariables("test/system_vars_config.toml")
		if err != nil {
			t.Error(err)
		}
		pu := config.NewParameterUnit(sv, nil, nil, nil)
		pu.SV.SkipCheckUser = true
		pu.SV.KillRountinesInterval = 0
		setPu("", pu)
		conn := &prepareResponseCaptureConn{}
		ioses, err := NewIOSession(conn, pu, "")
		require.NoError(t, err)
		proto := NewMysqlClientProtocol("", 0, ioses, 1024, sv)
		proto.capability &^= CLIENT_DEPRECATE_EOF
		proto.SetSession(&Session{
			feSessionImpl: feSessionImpl{
				txnHandler: &TxnHandler{},
			},
		})

		st := tree.NewPrepareString(
			tree.Identifier(getPrepareStmtName(1)),
			"select cast((? + ?) + 1 as decimal(30, 0)) as result",
		)
		stmts, err := mysql.Parse(ctx, st.Sql, 1)
		if err != nil {
			t.Error(err)
		}
		compCtx := plan.NewEmptyCompilerContext(newPlanTestProcess(t))
		preparePlan, err := buildPlan(context.TODO(), nil, compCtx, st)
		if err != nil {
			t.Error(err)
		}
		prepareStmt := &PrepareStmt{
			Name:        preparePlan.GetDcl().GetPrepare().GetName(),
			PreparePlan: preparePlan,
			PrepareStmt: stmts[0],
		}
		err = proto.SendPrepareResponse(ctx, prepareStmt)

		require.NoError(t, err)
		packets := splitProtocolPackets(t, conn.writes)
		require.Len(t, packets, 6)
		require.Len(t, packets[0], 12)
		require.Equal(t, byte(0), packets[0][0])
		require.Equal(t, uint32(1), binary.LittleEndian.Uint32(packets[0][1:]))
		require.Equal(t, uint16(1), binary.LittleEndian.Uint16(packets[0][5:]))
		require.Equal(t, uint16(2), binary.LittleEndian.Uint16(packets[0][7:]))
		require.Equal(t, byte(0), packets[0][9])
		require.Equal(t, uint16(0), binary.LittleEndian.Uint16(packets[0][10:]))

		for _, payload := range packets[1:3] {
			column := parsePrepareColumnDefinition(t, payload)
			require.Equal(t, "?", column.name)
			require.Equal(t, uint16(charsetBinary), column.charset)
			require.Equal(t, uint32(0), column.length)
			require.Equal(t, defines.MYSQL_TYPE_NULL, column.typ)
			require.Equal(t, uint16(0), column.flags)
			require.Equal(t, uint8(0), column.decimals)
		}
		require.Equal(t, byte(defines.EOFHeader), packets[3][0])

		resultColumn := parsePrepareColumnDefinition(t, packets[4])
		require.Equal(t, "result", resultColumn.name)
		require.Equal(t, uint16(charsetBinary), resultColumn.charset)
		require.Equal(t, uint32(31), resultColumn.length)
		require.Equal(t, defines.MYSQL_TYPE_NEWDECIMAL, resultColumn.typ)
		require.Equal(t, uint16(0), resultColumn.flags)
		require.Equal(t, uint8(0), resultColumn.decimals)
		require.Equal(t, byte(defines.EOFHeader), packets[5][0])

		ses := proto.GetSession()
		ses.errInfo = &errInfo{}
		ses.AppendWarningCount(2)
		conn.writes = nil
		require.NoError(t, proto.SendPrepareResponse(ctx, prepareStmt))
		packets = splitProtocolPackets(t, conn.writes)
		require.NotEmpty(t, packets)
		require.Equal(t, uint16(2), binary.LittleEndian.Uint16(packets[0][10:]))
	})

	t.Run("send Prepare response error", func(t *testing.T) {
		sv, err := getSystemVariables("test/system_vars_config.toml")
		if err != nil {
			t.Error(err)
		}
		pu := config.NewParameterUnit(sv, nil, nil, nil)
		pu.SV.SkipCheckUser = true
		pu.SV.KillRountinesInterval = 0
		setPu("", pu)
		ioses, err := NewIOSession(&testConn{}, pu, "")
		require.NoError(t, err)
		proto := NewMysqlClientProtocol("", 0, ioses, 1024, sv)

		st := tree.NewPrepareString("stmt1", "select ?, 1")
		stmts, err := mysql.Parse(ctx, st.Sql, 1)
		if err != nil {
			t.Error(err)
		}
		compCtx := plan.NewEmptyCompilerContext(newPlanTestProcess(t))
		preparePlan, err := buildPlan(context.TODO(), nil, compCtx, st)
		if err != nil {
			t.Error(err)
		}
		prepareStmt := &PrepareStmt{
			Name:        preparePlan.GetDcl().GetPrepare().GetName(),
			PreparePlan: preparePlan,
			PrepareStmt: stmts[0],
		}
		err = proto.SendPrepareResponse(ctx, prepareStmt)

		require.Error(t, err)
	})
}

func TestPreparedNumericFunctionBinaryProtocolMetadata(t *testing.T) {
	ctx := context.TODO()
	tests := []struct {
		name           string
		sql            string
		resultType     defines.MysqlType
		resultDecimals uint8
	}{
		{name: "sum", sql: "select sum(?) as result", resultType: defines.MYSQL_TYPE_DOUBLE, resultDecimals: mysqlDecimalNotSpecified},
		{name: "avg", sql: "select avg(?) as result", resultType: defines.MYSQL_TYPE_DOUBLE, resultDecimals: mysqlDecimalNotSpecified},
		{name: "window sum", sql: "select sum(?) over () as result", resultType: defines.MYSQL_TYPE_DOUBLE, resultDecimals: mysqlDecimalNotSpecified},
		{name: "ntile", sql: "select ntile(?) over () as result", resultType: defines.MYSQL_TYPE_LONGLONG},
		{name: "coalesce decimal", sql: "select coalesce(?,cast(0 as decimal(20,6))) as result", resultType: defines.MYSQL_TYPE_NEWDECIMAL, resultDecimals: 6},
		{name: "coalesce reversed decimal", sql: "select coalesce(cast(0 as decimal(20,6)),?) as result", resultType: defines.MYSQL_TYPE_NEWDECIMAL, resultDecimals: 6},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			conn := &prepareResponseCaptureConn{}
			proto, proc, prepareStmt := newBinaryPrepareProtocolTestCaseWithConn(t, test.sql, conn)
			proto.capability &^= CLIENT_DEPRECATE_EOF
			defer func() {
				proc.SetPrepareParams(nil)
				prepareStmt.clearBinaryParamState(proc)
			}()

			prepare := prepareStmt.PreparePlan.GetDcl().GetPrepare()
			require.Equal(t, []int32{int32(types.T_any)}, prepare.ParamTypes)
			require.NoError(t, proto.SendPrepareResponse(ctx, prepareStmt))

			packets := splitProtocolPackets(t, conn.writes)
			require.Len(t, packets, 5)
			require.Equal(t, uint16(1), binary.LittleEndian.Uint16(packets[0][5:]))
			require.Equal(t, uint16(1), binary.LittleEndian.Uint16(packets[0][7:]))

			parameter := parsePrepareColumnDefinition(t, packets[1])
			require.Equal(t, "?", parameter.name)
			require.Equal(t, defines.MYSQL_TYPE_NULL, parameter.typ)
			require.Equal(t, byte(defines.EOFHeader), packets[2][0])

			result := parsePrepareColumnDefinition(t, packets[3])
			require.Equal(t, "result", result.name)
			require.Equal(t, test.resultType, result.typ)
			require.Equal(t, test.resultDecimals, result.decimals)
			require.Equal(t, byte(defines.EOFHeader), packets[4][0])
		})
	}
}

func TestPreparedRankingWindowBinaryProtocolMetadata(t *testing.T) {
	ctx := context.TODO()
	conn := &prepareResponseCaptureConn{}
	proto, _, prepareStmt := newBinaryPrepareProtocolTestCaseWithConn(t,
		"select row_number() over () as row_num, rank() over () as rank_num, "+
			"dense_rank() over () as dense_rank_num, percent_rank() over () as percent_rank_num",
		conn)
	proto.capability &^= CLIENT_DEPRECATE_EOF

	require.NoError(t, proto.SendPrepareResponse(ctx, prepareStmt))

	packets := splitProtocolPackets(t, conn.writes)
	require.Len(t, packets, 6)
	require.Equal(t, uint16(4), binary.LittleEndian.Uint16(packets[0][5:]))
	require.Equal(t, uint16(0), binary.LittleEndian.Uint16(packets[0][7:]))

	for i, name := range []string{"row_num", "rank_num", "dense_rank_num"} {
		column := parsePrepareColumnDefinition(t, packets[i+1])
		require.Equal(t, name, column.name)
		require.Equal(t, defines.MYSQL_TYPE_LONGLONG, column.typ)
		require.Equal(t, uint16(defines.UNSIGNED_FLAG), column.flags&uint16(defines.UNSIGNED_FLAG))
	}

	percentRank := parsePrepareColumnDefinition(t, packets[4])
	require.Equal(t, "percent_rank_num", percentRank.name)
	require.Equal(t, defines.MYSQL_TYPE_DOUBLE, percentRank.typ)
	require.Zero(t, percentRank.flags&uint16(defines.UNSIGNED_FLAG))
	require.Equal(t, byte(defines.EOFHeader), packets[5][0])
}

func TestPreparedFloatingPointBinaryProtocolMetadata(t *testing.T) {
	ctx := context.TODO()
	tests := []struct {
		name     string
		sql      string
		typ      defines.MysqlType
		decimals uint8
	}{
		{name: "float", sql: "select cast(12.3 as float) as result", typ: defines.MYSQL_TYPE_FLOAT, decimals: mysqlDecimalNotSpecified},
		{name: "double", sql: "select cast(12.3 as double) as result", typ: defines.MYSQL_TYPE_DOUBLE, decimals: mysqlDecimalNotSpecified},
		{name: "bf16", sql: "select cast(12.3 as bf16) as result", typ: defines.MYSQL_TYPE_FLOAT, decimals: mysqlDecimalNotSpecified},
		{name: "float16", sql: "select cast(12.3 as float16) as result", typ: defines.MYSQL_TYPE_FLOAT, decimals: mysqlDecimalNotSpecified},
		{name: "float8", sql: "select cast(12.3 as float8) as result", typ: defines.MYSQL_TYPE_FLOAT, decimals: mysqlDecimalNotSpecified},
		{name: "float4", sql: "select cast(1.5 as float4) as result", typ: defines.MYSQL_TYPE_FLOAT, decimals: mysqlDecimalNotSpecified},
		{name: "fixed float", sql: "select cast(12.3 as float(6, 2)) as result", typ: defines.MYSQL_TYPE_FLOAT, decimals: 2},
		{name: "fixed double", sql: "select cast(12.3 as double(6, 2)) as result", typ: defines.MYSQL_TYPE_DOUBLE, decimals: 2},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			conn := &prepareResponseCaptureConn{}
			proto, _, prepareStmt := newBinaryPrepareProtocolTestCaseWithConn(t, test.sql, conn)
			proto.capability &^= CLIENT_DEPRECATE_EOF

			require.NoError(t, proto.SendPrepareResponse(ctx, prepareStmt))

			packets := splitProtocolPackets(t, conn.writes)
			require.Len(t, packets, 3)
			require.Equal(t, uint16(1), binary.LittleEndian.Uint16(packets[0][5:]))
			require.Equal(t, uint16(0), binary.LittleEndian.Uint16(packets[0][7:]))

			result := parsePrepareColumnDefinition(t, packets[1])
			require.Equal(t, "result", result.name)
			require.Equal(t, test.typ, result.typ)
			require.Equal(t, test.decimals, result.decimals)
			require.Equal(t, byte(defines.EOFHeader), packets[2][0])
		})
	}
}

func TestPreparedBinaryStringResultMetadata(t *testing.T) {
	ctx := context.TODO()
	tests := []struct {
		name   string
		sql    string
		typ    defines.MysqlType
		length uint32
	}{
		{name: "default char is binary", sql: "select char(65, 66) as result", typ: defines.MYSQL_TYPE_VAR_STRING, length: 8},
		{name: "bounded binary repeat", sql: "select repeat(X'61', 2) as result", typ: defines.MYSQL_TYPE_VAR_STRING, length: 2},
		{name: "constant pad bounds blob", sql: "select lpad(cast(X'61' as blob), 2, X'62') as result", typ: defines.MYSQL_TYPE_VAR_STRING, length: 8},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			conn := &prepareResponseCaptureConn{}
			proto, _, prepareStmt := newBinaryPrepareProtocolTestCaseWithConn(t, test.sql, conn)
			proto.capability &^= CLIENT_DEPRECATE_EOF
			require.NoError(t, proto.SendPrepareResponse(ctx, prepareStmt))

			packets := splitProtocolPackets(t, conn.writes)
			require.Len(t, packets, 3)
			result := parsePrepareColumnDefinition(t, packets[1])
			require.Equal(t, "result", result.name)
			require.Equal(t, test.typ, result.typ)
			require.Equal(t, uint16(charsetBinary), result.charset)
			require.Equal(t, test.length, result.length)
			require.NotZero(t, result.flags&uint16(defines.BINARY_FLAG))
		})
	}
}

func TestJsonQuoteBinaryProtocolMetadata(t *testing.T) {
	ctx := context.TODO()
	for _, test := range []struct {
		name        string
		sql         string
		packetCount int
		resultIndex int
		typ         defines.MysqlType
		length      uint32
		compilerCtx plan.CompilerContext
	}{
		{
			name:        "literal",
			sql:         "select json_quote('abc') as result",
			packetCount: 3,
			resultIndex: 1,
			typ:         defines.MYSQL_TYPE_VAR_STRING,
			length:      80,
		},
		{
			name:        "prepared parameter",
			sql:         "select json_quote(?) as result",
			packetCount: 5,
			resultIndex: 3,
			typ:         defines.MYSQL_TYPE_MEDIUM_BLOB,
			length:      393200,
		},
		{
			name:        "null literal",
			sql:         "select json_quote(null) as result",
			packetCount: 3,
			resultIndex: 1,
			typ:         defines.MYSQL_TYPE_VAR_STRING,
			length:      8,
		},
		{
			name:        "text column",
			sql:         "select json_quote(rel_createsql) as result from mo_catalog.mo_tables",
			packetCount: 3,
			resultIndex: 1,
			typ:         defines.MYSQL_TYPE_LONG_BLOB,
			length:      uint32(types.MaxLongTextLen),
			compilerCtx: plan.NewMockCompilerContext(false, newPlanTestProcess(t)),
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			conn := &prepareResponseCaptureConn{}
			compilerCtx := test.compilerCtx
			if compilerCtx == nil {
				compilerCtx = plan.NewEmptyCompilerContext(newPlanTestProcess(t))
			}
			proto, proc, prepareStmt := newBinaryPrepareProtocolTestCaseWithConnAndContext(
				t, test.sql, conn, compilerCtx)
			proto.capability &^= CLIENT_DEPRECATE_EOF
			defer func() {
				proc.SetPrepareParams(nil)
				prepareStmt.clearBinaryParamState(proc)
			}()
			require.NoError(t, proto.SendPrepareResponse(ctx, prepareStmt))
			packets := splitProtocolPackets(t, conn.writes)
			require.Len(t, packets, test.packetCount)
			result := parsePrepareColumnDefinition(t, packets[test.resultIndex])
			require.Equal(t, "result", result.name)
			require.Equal(t, test.typ, result.typ)
			require.Equal(t, uint16(utf8mb4BinCollationID), result.charset)
			require.Equal(t, test.length, result.length)
		})
	}
}

func TestPreparedExpandingTextResultMetadata(t *testing.T) {
	ctx := context.TODO()
	for _, test := range []struct {
		name string
		sql  string
	}{
		{name: "replace", sql: "select replace(cast(repeat('a', 40000) as text), 'a', 'bb') as result"},
	} {
		t.Run(test.name, func(t *testing.T) {
			conn := &prepareResponseCaptureConn{}
			proto, _, prepareStmt := newBinaryPrepareProtocolTestCaseWithConn(t, test.sql, conn)
			proto.capability &^= CLIENT_DEPRECATE_EOF
			require.NoError(t, proto.SendPrepareResponse(ctx, prepareStmt))

			packets := splitProtocolPackets(t, conn.writes)
			require.Len(t, packets, 3)
			result := parsePrepareColumnDefinition(t, packets[1])
			require.Equal(t, "result", result.name)
			require.Equal(t, defines.MYSQL_TYPE_BLOB, result.typ)
			require.Equal(t, uint16(Utf8mb4CollationID), result.charset)
			require.Zero(t, result.flags&uint16(defines.BINARY_FLAG))
		})
	}
}

func TestPreparedSetBinaryProtocolReportsAndReplacesParameters(t *testing.T) {
	ctx := context.TODO()
	conn := &prepareResponseCaptureConn{}
	proto, proc, prepareStmt := newBinaryPrepareProtocolTestCaseWithConn(
		t, "set @first = ? + 1, @second = ?", conn)
	proto.capability &^= CLIENT_DEPRECATE_EOF
	defer func() {
		proc.SetPrepareParams(nil)
		prepareStmt.clearBinaryParamState(proc)
	}()

	prepare := prepareStmt.PreparePlan.GetDcl().GetPrepare()
	require.Len(t, prepare.ParamTypes, 2)
	require.NoError(t, proto.SendPrepareResponse(ctx, prepareStmt))

	packets := splitProtocolPackets(t, conn.writes)
	require.Len(t, packets, 4)
	require.Equal(t, uint16(0), binary.LittleEndian.Uint16(packets[0][5:]))
	require.Equal(t, uint16(2), binary.LittleEndian.Uint16(packets[0][7:]))
	for _, payload := range packets[1:3] {
		column := parsePrepareColumnDefinition(t, payload)
		require.Equal(t, "?", column.name)
	}
	require.Equal(t, byte(defines.EOFHeader), packets[3][0])

	// The first execution supplies a numeric value and text value. The second
	// supplies a different numeric value and NULL, proving that no old text
	// parameter is appended to or reused by the prepared SET statement.
	require.NoError(t, proto.ParseExecuteData(ctx, proc, prepareStmt,
		buildPreparedSetExecutePacket(proto, 0, 41, "first"), 0))
	proc.SetPrepareParams(prepareStmt.params)
	require.Equal(t, 2, proc.GetPrepareParams().Length())
	require.Equal(t, "41", proc.GetPrepareParams().GetStringAt(0))
	require.Equal(t, "first", proc.GetPrepareParams().GetStringAt(1))
	require.False(t, proc.GetPrepareParams().GetNulls().Contains(1))

	require.NoError(t, proto.ParseExecuteData(ctx, proc, prepareStmt,
		buildPreparedSetExecutePacket(proto, 1<<1, 9, ""), 0))
	proc.SetPrepareParams(prepareStmt.params)
	require.Equal(t, 2, proc.GetPrepareParams().Length())
	require.Equal(t, "9", proc.GetPrepareParams().GetStringAt(0))
	require.True(t, proc.GetPrepareParams().GetNulls().Contains(1))
}

func TestParseExecuteDataAcceptsReadOnlyCursorFlag(t *testing.T) {
	ctx := context.TODO()
	proto, proc, prepareStmt := newBinaryPrepareProtocolTestCase(t, "select ?")
	defer prepareStmt.clearBinaryParamState(proc)

	data := buildStringExecutePacket(proto, defines.MYSQL_TYPE_VAR_STRING, "cursor")
	data[0] = 1 // CURSOR_TYPE_READ_ONLY
	require.NoError(t, proto.ParseExecuteData(ctx, proc, prepareStmt, data, 0))
	require.True(t, prepareStmt.cursorRequested)

	prepareStmt.clearBinaryParamState(proc)
	data[0] = 0 // CURSOR_TYPE_NO_CURSOR
	require.NoError(t, proto.ParseExecuteData(ctx, proc, prepareStmt, data, 0))
	require.False(t, prepareStmt.cursorRequested)

	data[0] = 2 // CURSOR_TYPE_SCROLLABLE is not supported
	require.Error(t, proto.ParseExecuteData(ctx, proc, prepareStmt, data, 0))
	require.False(t, prepareStmt.cursorRequested)
}

func FuzzParseExecuteData(f *testing.F) {
	ctx := context.TODO()
	proc := testutil.NewProcess(f)
	sv, err := getSystemVariables("test/system_vars_config.toml")
	if err != nil {
		f.Error(err)
	}
	pu := config.NewParameterUnit(sv, nil, nil, nil)
	pu.SV.SkipCheckUser = true
	pu.SV.KillRountinesInterval = 0
	setSessionAlloc("", NewLeakCheckAllocator())
	setPu("", pu)
	ioses, err := NewIOSession(&testConn{}, pu, "")
	if err != nil {
		f.Error(err)
	}
	proto := NewMysqlClientProtocol("", 0, ioses, 1024, sv)

	st := tree.NewPrepareString(tree.Identifier(getPrepareStmtName(1)), "select ?, 1")
	stmts, err := mysql.Parse(ctx, st.Sql, 1)
	if err != nil {
		f.Error(err)
	}
	compCtx := plan.NewEmptyCompilerContext(newPlanTestProcess(f))
	preparePlan, err := buildPlan(context.TODO(), nil, compCtx, st)
	if err != nil {
		f.Error(err)
	}
	prepareStmt := &PrepareStmt{
		Name:        preparePlan.GetDcl().GetPrepare().GetName(),
		PreparePlan: preparePlan,
		PrepareStmt: stmts[0],
		params:      vector.NewVec(types.T_varchar.ToType(), proc.Mp()),
		paramsMP:    proc.Mp(),
	}

	var testData []byte
	testData = append(testData, 0)          //flag
	testData = append(testData, 0, 0, 0, 0) // skip iteration-count
	nullBitmapLen := (1 + 7) >> 3
	//nullBitmapLen
	for i := 0; i < nullBitmapLen; i++ {
		testData = append(testData, 0)
	}
	testData = append(testData, 1)                              // new param bound flag
	testData = append(testData, uint8(defines.MYSQL_TYPE_TINY)) // type
	testData = append(testData, 0)                              //is unsigned
	testData = append(testData, 10)                             //tiny value

	f.Add(testData)

	testData = []byte{}
	testData = append(testData, 0)          //flag
	testData = append(testData, 0, 0, 0, 0) // skip iteration-count
	nullBitmapLen = (1 + 7) >> 3
	//nullBitmapLen
	for i := 0; i < nullBitmapLen; i++ {
		testData = append(testData, 0)
	}
	testData = append(testData, 1)                              // new param bound flag
	testData = append(testData, uint8(defines.MYSQL_TYPE_TINY)) // type
	testData = append(testData, 0)                              //is unsigned
	testData = append(testData, 4)                              //tiny value
	f.Add(testData)

	f.Fuzz(func(t *testing.T, data []byte) {
		proto.ParseExecuteData(ctx, proc, prepareStmt, data, 0)
	})
}

func newBinaryPrepareProtocolTestCase(t *testing.T, sql string) (*MysqlProtocolImpl, *process.Process, *PrepareStmt) {
	return newBinaryPrepareProtocolTestCaseWithConn(t, sql, &testConn{})
}

func newBinaryPrepareProtocolTestCaseWithConn(t *testing.T, sql string, conn net.Conn) (*MysqlProtocolImpl, *process.Process, *PrepareStmt) {
	return newBinaryPrepareProtocolTestCaseWithConnAndContext(t, sql, conn, plan.NewEmptyCompilerContext(newPlanTestProcess(t)))
}

func newBinaryPrepareProtocolTestCaseWithConnAndContext(
	t *testing.T, sql string, conn net.Conn, compCtx plan.CompilerContext,
) (*MysqlProtocolImpl, *process.Process, *PrepareStmt) {
	t.Helper()
	ctx := context.TODO()
	sv, err := getSystemVariables("test/system_vars_config.toml")
	require.NoError(t, err)

	pu := config.NewParameterUnit(sv, nil, nil, nil)
	pu.SV.SkipCheckUser = true
	pu.SV.KillRountinesInterval = 0
	setSessionAlloc("", NewLeakCheckAllocator())
	setPu("", pu)

	ioses, err := NewIOSession(conn, pu, "")
	require.NoError(t, err)

	proto := NewMysqlClientProtocol("", 0, ioses, 1024, sv)
	proto.SetSession(&Session{feSessionImpl: feSessionImpl{txnHandler: &TxnHandler{}}})
	proc := testutil.NewProcess(t)

	st := tree.NewPrepareString(tree.Identifier(getPrepareStmtName(1)), sql)
	stmts, err := mysql.Parse(ctx, st.Sql, 1)
	require.NoError(t, err)
	preparePlan, err := buildPlan(ctx, nil, compCtx, st)
	require.NoError(t, err)

	prepareStmt := &PrepareStmt{
		Name:                preparePlan.GetDcl().GetPrepare().GetName(),
		PreparePlan:         preparePlan,
		PrepareStmt:         stmts[0],
		getFromSendLongData: make(map[int]struct{}),
	}
	return proto, proc, prepareStmt
}

func TestPrepareStmtCloseAfterBinaryParamParsing(t *testing.T) {
	ctx := context.TODO()
	proto, proc, prepareStmt := newBinaryPrepareProtocolTestCase(t, "select ?")
	testData := []byte{0, 0, 0, 0, 0, 0, 1, uint8(defines.MYSQL_TYPE_TINY), 0, 10}
	require.NoError(t, proto.ParseExecuteData(ctx, proc, prepareStmt, testData, 0))
	require.Same(t, proc, prepareStmt.proc)
	require.NotPanics(t, func() {
		prepareStmt.Close()
	})
}

func TestParseExecuteDataWithJSONParam(t *testing.T) {
	ctx := context.TODO()
	proto, proc, prepareStmt := newBinaryPrepareProtocolTestCase(t, "select ?")

	jsonPayload := append([]byte(`{"k":"`), bytes.Repeat([]byte{'v'}, 300)...)
	jsonPayload = append(jsonPayload, []byte(`"}`)...)

	testData := make([]byte, 8+2+9+len(jsonPayload))
	copy(testData, []byte{0, 0, 0, 0, 0, 0, 1, uint8(defines.MYSQL_TYPE_JSON), 0})
	pos := proto.writeStringLenEnc(testData, 9, string(jsonPayload))
	testData = testData[:pos]

	require.NoError(t, proto.ParseExecuteData(ctx, proc, prepareStmt, testData, 0))
	require.Equal(t, string(jsonPayload), prepareStmt.params.GetStringAt(0))
}

func TestParseExecuteDataRejectsTruncatedTemporalParam(t *testing.T) {
	ctx := context.TODO()
	// Each case declares a temporal payload length but supplies no payload bytes,
	// so the fixed-offset readers would read past the buffer. The length guard must
	// turn that into an error (which the caller maps to ROW_COUNT() = -1) instead of
	// panicking.
	cases := []struct {
		name   string
		tp     defines.MysqlType
		length byte
	}{
		{"time-8", defines.MYSQL_TYPE_TIME, 8},
		{"time-12", defines.MYSQL_TYPE_TIME, 12},
		{"date-4", defines.MYSQL_TYPE_DATE, 4},
		{"datetime-7", defines.MYSQL_TYPE_DATETIME, 7},
		{"timestamp-11", defines.MYSQL_TYPE_TIMESTAMP, 11},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			proto, proc, prepareStmt := newBinaryPrepareProtocolTestCase(t, "select ?")
			// null bitmap (not null) + new-params-bound flag + type + declared length,
			// but the declared temporal payload is missing.
			testData := []byte{0, 0, 0, 0, 0, 0, 1, byte(c.tp), 0, c.length}
			require.NotPanics(t, func() {
				err := proto.ParseExecuteData(ctx, proc, prepareStmt, testData, 0)
				require.Error(t, err)
			})
		})
	}
}

func TestParseExecuteDataPreservesExactJsonOrderingParams(t *testing.T) {
	const sql = "select json_extract('{\"a\":1}', '$.a') >= ?"

	tests := []struct {
		name       string
		makePacket func(*MysqlProtocolImpl) []byte
		want       string
		wantNull   bool
	}{
		{
			name: "signed longlong adjacent to two to the fifty-third",
			makePacket: func(*MysqlProtocolImpl) []byte {
				return buildLongLongExecutePacket(9007199254740993, false)
			},
			want: "9007199254740993",
		},
		{
			name: "unsigned longlong maximum",
			makePacket: func(*MysqlProtocolImpl) []byte {
				return buildLongLongExecutePacket(math.MaxUint64, true)
			},
			want: "18446744073709551615",
		},
		{
			name: "high precision decimal",
			makePacket: func(proto *MysqlProtocolImpl) []byte {
				return buildStringExecutePacket(proto, defines.MYSQL_TYPE_DECIMAL, "0.123456789123456789")
			},
			want: "0.123456789123456789",
		},
		{
			name: "invalid var string preserved for cast validation",
			makePacket: func(proto *MysqlProtocolImpl) []byte {
				return buildStringExecutePacket(proto, defines.MYSQL_TYPE_VAR_STRING, "not-json")
			},
			want: "not-json",
		},
		{
			name: "null",
			makePacket: func(*MysqlProtocolImpl) []byte {
				return buildNullExecutePacket(defines.MYSQL_TYPE_LONGLONG)
			},
			wantNull: true,
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			ctx := context.TODO()
			proto, proc, prepareStmt := newBinaryPrepareProtocolTestCase(t, sql)
			require.NoError(t, proto.ParseExecuteData(ctx, proc, prepareStmt, test.makePacket(proto), 0))
			require.Equal(t, types.T_text, prepareStmt.params.GetType().Oid)
			require.Equal(t, test.wantNull, prepareStmt.params.GetNulls().Contains(0))
			if !test.wantNull {
				require.Equal(t, test.want, prepareStmt.params.GetStringAt(0))
			}
		})
	}
}

func TestParseExecuteDataPreparedJSONDecimalComparisonIsExact(t *testing.T) {
	const query = `select json_extract(
		json_array(cast(9007199254740992.1 as decimal(20,1))), '$[0]') = ?`
	ctx := context.Background()
	proto, proc, prepareStmt := newBinaryPrepareProtocolTestCase(t, query)
	defer prepareStmt.clearBinaryParamState(proc)

	require.NoError(t, proto.ParseExecuteData(ctx, proc, prepareStmt,
		buildStringExecutePacket(
			proto, defines.MYSQL_TYPE_NEWDECIMAL, "9007199254740993.1"), 0))
	proc.SetPrepareParams(prepareStmt.params)
	installTestTypedPrepareParams(t, proc, types.New(types.T_decimal128, 38, 1))

	preparedPlan := prepareStmt.PreparePlan.GetDcl().GetPrepare().Plan.GetQuery()
	require.NotEmpty(t, preparedPlan.Steps)
	projectNode := preparedPlan.Nodes[preparedPlan.Steps[len(preparedPlan.Steps)-1]]
	require.Len(t, projectNode.ProjectList, 1)
	executor, err := colexec.NewExpressionExecutor(proc, projectNode.ProjectList[0])
	require.NoError(t, err)
	defer executor.Free()

	result, err := executor.Eval(proc, []*batch.Batch{batch.EmptyForConstFoldBatch}, nil)
	require.NoError(t, err)
	require.Equal(t, types.T_bool, result.GetType().Oid)
	require.False(t, vector.GetFixedAtNoTypeCheck[bool](result, 0),
		"COM_STMT_EXECUTE DECIMAL must not round adjacent exact values through FLOAT64")
}

// executeBinaryFloat32Prepared drives a COM_STMT_EXECUTE carrying FLOAT 0.1
// through the production EXECUTE binding and evaluates the runtime projection.
func executeBinaryFloat32Prepared(t *testing.T, connID uint32, query string) *vector.Vector {
	t.Helper()
	ses, prepareStmt, cw, execCtx := newPreparedExecuteEnvForSQL(t, connID, query)
	t.Cleanup(func() {
		cw.proc.SetPrepareParams(nil)
		prepareStmt.Close()
	})
	setSessionAlloc("", NewLeakCheckAllocator())
	ioses, err := NewIOSession(&testConn{}, getPu(""), "")
	require.NoError(t, err)
	t.Cleanup(func() { _ = ioses.Close() })
	proto := NewMysqlClientProtocol("", 0, ioses, 1024, getPu("").SV)
	proto.SetSession(ses)

	// This is the binary COM_STMT_EXECUTE shape emitted for MYSQL_TYPE_FLOAT:
	// no cursor, iteration-count 1, one non-NULL parameter, and a 4-byte
	// IEEE-754 payload.  The parser stores the payload in the text transport
	// vector, while ParamTypes retains the concrete wire domain.
	require.NoError(t, proto.ParseExecuteData(
		execCtx.reqCtx, cw.proc, prepareStmt, buildFloat32ExecutePacket(float32(0.1)), 0))
	require.Equal(t, []byte{byte(defines.MYSQL_TYPE_FLOAT), 0}, prepareStmt.ParamTypes)
	require.Equal(t, "0.1", prepareStmt.params.GetStringAt(0))
	runtimeType, ok := binaryProtocolPrepareParamType(
		defines.MYSQL_TYPE_FLOAT, false, prepareStmt.params.GetRawBytesAt(0))
	require.True(t, ok)
	require.Equal(t, types.T_float32, runtimeType.Oid)

	_, runtimePlan, stmt, _, owned, err := initExecuteStmtParam(execCtx, ses, cw, nil, prepareStmt.Name)
	if owned && stmt != nil {
		t.Cleanup(stmt.Free)
	}
	require.NoError(t, err)
	queryPlan := runtimePlan.GetQuery()
	projectNode := queryPlan.Nodes[queryPlan.Steps[len(queryPlan.Steps)-1]]
	require.Len(t, projectNode.ProjectList, 1)
	executor, err := colexec.NewExpressionExecutor(cw.proc, projectNode.ProjectList[0])
	require.NoError(t, err)
	t.Cleanup(executor.Free)
	result, err := executor.Eval(cw.proc, []*batch.Batch{batch.EmptyForConstFoldBatch}, nil)
	require.NoError(t, err)
	return result
}

func TestParseExecuteDataMemberOfBinaryFloat32PreservesConcreteType(t *testing.T) {
	result := executeBinaryFloat32Prepared(t, 3196, `select ? member of ('[0.10000000149011612]')`)
	require.Equal(t, types.T_int64, result.GetType().Oid)
	require.Equal(t, int64(1), vector.GetFixedAtNoTypeCheck[int64](result, 0))
}

func TestParseExecuteDataPreparedJSONArrayInsertBinaryFloat32PreservesConcreteType(t *testing.T) {
	result := executeBinaryFloat32Prepared(t, 3236, `select json_array_insert('[0]', '$[0]', ?)`)
	require.Equal(t, types.T_json, result.GetType().Oid)
	require.False(t, result.IsNull(0))
	require.Equal(t, `[0.10000000149011612, 0]`, types.DecodeJson(result.GetBytesAt(0)).String())
}

func TestParseExecuteDataDecimalRebindsPreparedAbsExactly(t *testing.T) {
	const value = "12345678901234567890123456789012345.6789"
	ctx := context.TODO()
	proto, proc, prepareStmt := newBinaryPrepareProtocolTestCase(t, "select abs(?)")
	defer prepareStmt.clearBinaryParamState(proc)

	// Drive the same COM_STMT_EXECUTE decoder used by clients.  DECIMAL values
	// are length-encoded text on the wire, but their declared type must survive
	// into execute-time ABS rebinding instead of being coerced through DOUBLE.
	require.NoError(t, proto.ParseExecuteData(ctx, proc, prepareStmt,
		buildStringExecutePacket(proto, defines.MYSQL_TYPE_NEWDECIMAL, value), 0))
	require.Equal(t, []byte{byte(defines.MYSQL_TYPE_NEWDECIMAL), 0}, prepareStmt.ParamTypes)
	proc.SetPrepareParamsWithIsBin(prepareStmt.params, []bool{false})
	values, err := preparedParamValues(proc, nil, prepareStmt.ParamTypes,
		[]types.StringConversionKind{types.StringConversionDecimal})
	require.NoError(t, err)
	require.Len(t, values, 1)
	param := mustParamValue(values[0])
	// The packet spelling is decoded once into its canonical lexeme.
	_, _, canonical, ok := plan.PreparedDecimalRuntimeDomains(value)
	require.True(t, ok)
	require.Equal(t, canonical, param.Value)
	require.True(t, param.HasRuntimeType)
	require.Equal(t, types.T_decimal256, param.RuntimeType.Oid)

	runtimePlan, specialized, err := plan.FillValuesOfParamsInPlanWithPreparedNumericOverload(
		ctx, prepareStmt.PreparePlan.GetDcl().GetPrepare().Plan, values)
	require.NoError(t, err)
	require.True(t, specialized)
	var findAbs func(*planPb.Expr) *planPb.Expr
	findAbs = func(expr *planPb.Expr) *planPb.Expr {
		if expr == nil {
			return nil
		}
		if fn := expr.GetF(); fn != nil {
			if fn.Func.GetObjName() == "abs" {
				return expr
			}
			for _, arg := range fn.Args {
				if found := findAbs(arg); found != nil {
					return found
				}
			}
		}
		return nil
	}
	var abs *planPb.Expr
	for _, node := range runtimePlan.GetQuery().Nodes {
		if node != nil {
			for _, projection := range node.ProjectList {
				if abs = findAbs(projection); abs != nil {
					break
				}
			}
		}
		if abs != nil {
			break
		}
	}
	require.NotNil(t, abs)
	require.Equal(t, int32(types.T_decimal256), abs.Typ.Id)
	require.Equal(t, int32(types.T_decimal256), abs.GetF().Args[0].Typ.Id)
}

func TestParseExecuteDataBitCountMarkerUsesPacketDomain(t *testing.T) {
	for _, tc := range []struct {
		name       string
		packet     func(*MysqlProtocolImpl) []byte
		paramKind  types.StringConversionKind
		want       uint64
		specialize bool
	}{
		{
			name: "var string keeps binary marker default",
			packet: func(proto *MysqlProtocolImpl) []byte {
				return buildStringExecutePacket(proto, defines.MYSQL_TYPE_VAR_STRING, "64")
			},
			want: 7,
		},
		{
			name: "blob keeps binary marker default",
			packet: func(proto *MysqlProtocolImpl) []byte {
				return buildStringExecutePacket(proto, defines.MYSQL_TYPE_BLOB, "64")
			},
			want: 7,
		},
		{
			name:       "integer rebinds numeric overload",
			packet:     func(*MysqlProtocolImpl) []byte { return buildLongLongExecutePacket(64, false) },
			paramKind:  types.StringConversionInteger,
			want:       1,
			specialize: true,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			proto, proc, prepareStmt := newBinaryPrepareProtocolTestCase(t, "select bit_count(?)")
			defer func() {
				proc.SetPrepareParams(nil)
				prepareStmt.Close()
			}()
			require.NoError(t, proto.ParseExecuteData(ctx, proc, prepareStmt, tc.packet(proto), 0))
			proc.SetPrepareParamsWithIsBin(prepareStmt.params, []bool{false})
			values, err := preparedParamValues(proc, nil, prepareStmt.ParamTypes,
				[]types.StringConversionKind{tc.paramKind})
			require.NoError(t, err)
			runtimePlan, specialized, err := plan.FillValuesOfParamsInPlanWithSpecialization(
				ctx, prepareStmt.PreparePlan.GetDcl().GetPrepare().Plan, values)
			require.NoError(t, err)
			require.Equal(t, tc.specialize, specialized)

			query := runtimePlan.GetQuery()
			require.NotEmpty(t, query.Steps)
			project := query.Nodes[query.Steps[len(query.Steps)-1]]
			require.Len(t, project.ProjectList, 1)
			executor, err := colexec.NewExpressionExecutor(proc, project.ProjectList[0])
			require.NoError(t, err)
			defer executor.Free()
			result, err := executor.Eval(proc, []*batch.Batch{batch.EmptyForConstFoldBatch}, nil)
			require.NoError(t, err)
			require.Equal(t, tc.want, vector.GetFixedAtNoTypeCheck[uint64](result, 0))
		})
	}
}

func TestParseExecuteDataPreservesYearWireType(t *testing.T) {
	data := make([]byte, 11)
	copy(data, []byte{0, 0, 0, 0, 0, 0, 1, byte(defines.MYSQL_TYPE_YEAR), 0})
	binary.LittleEndian.PutUint16(data[9:], 2024)

	ctx := context.TODO()
	proto, proc, prepareStmt := newBinaryPrepareProtocolTestCase(t, "select ?")
	require.NoError(t, proto.ParseExecuteData(ctx, proc, prepareStmt, data, 0))
	require.Equal(t, "2024", prepareStmt.params.GetStringAt(0))
	require.Equal(t, []byte{byte(defines.MYSQL_TYPE_YEAR), 0}, prepareStmt.ParamTypes)
}

func TestParseExecuteDataPreservesStringDomainAcrossRebinds(t *testing.T) {
	ctx := context.TODO()
	proto, proc, prepareStmt := newBinaryPrepareProtocolTestCase(t, "select ?")
	defer func() {
		proc.SetPrepareParams(nil)
		prepareStmt.Close()
	}()

	for _, tc := range []struct {
		mysqlType defines.MysqlType
		binary    bool
	}{
		{mysqlType: defines.MYSQL_TYPE_BLOB, binary: true},
		{mysqlType: defines.MYSQL_TYPE_VAR_STRING, binary: false},
		{mysqlType: defines.MYSQL_TYPE_LONG_BLOB, binary: true},
	} {
		require.NoError(t, proto.ParseExecuteData(ctx, proc, prepareStmt,
			buildStringExecutePacket(proto, tc.mysqlType, "中中"), 0))
		require.Equal(t, []byte{byte(tc.mysqlType), 0}, prepareStmt.ParamTypes)
		proc.SetPrepareParams(prepareStmt.params)
		require.Equal(t, tc.binary,
			binaryProtocolPrepareParamIsBinaryString(defines.MysqlType(prepareStmt.ParamTypes[0])))
		require.Equal(t, "中中", proc.GetPrepareParams().GetStringAt(0))
	}
}

func buildStringExecutePacket(proto *MysqlProtocolImpl, tp defines.MysqlType, payload string) []byte {
	data := make([]byte, 8+2+9+len(payload))
	copy(data, []byte{0, 1, 0, 0, 0, 0, 1, byte(tp), 0})
	pos := proto.writeStringLenEnc(data, 9, payload)
	return data[:pos]
}

func buildStringExecutePacketForParams(
	proto *MysqlProtocolImpl,
	types []defines.MysqlType,
	payloads []string,
) []byte {
	if len(types) != len(payloads) {
		panic("parameter type and payload counts differ")
	}
	dataLen := 7 + len(types)*2
	for _, payload := range payloads {
		dataLen += 9 + len(payload)
	}
	data := make([]byte, dataLen)
	copy(data, []byte{0, 1, 0, 0, 0, 0, 1})
	pos := 7
	for _, tp := range types {
		data[pos] = byte(tp)
		pos++
		data[pos] = 0
		pos++
	}
	for _, payload := range payloads {
		pos = proto.writeStringLenEnc(data, pos, payload)
	}
	return data[:pos]
}

func buildDateExecutePacketForParams(
	types []defines.MysqlType,
	year uint16,
	month, day byte,
) []byte {
	data := make([]byte, 7+len(types)*2+len(types)*5)
	copy(data, []byte{0, 1, 0, 0, 0, 0, 1})
	pos := 7
	for _, tp := range types {
		data[pos] = byte(tp)
		pos++
		data[pos] = 0
		pos++
	}
	for range types {
		data[pos] = 4
		binary.LittleEndian.PutUint16(data[pos+1:pos+3], year)
		data[pos+3] = month
		data[pos+4] = day
		pos += 5
	}
	return data[:pos]
}

func buildFloat32ExecutePacket(value float32) []byte {
	data := make([]byte, 13)
	// flag, iteration-count=1, null bitmap, new-params-bound, type, value
	copy(data, []byte{0, 1, 0, 0, 0, 0, 1, byte(defines.MYSQL_TYPE_FLOAT), 0})
	binary.LittleEndian.PutUint32(data[9:], math.Float32bits(value))
	return data
}

func buildTinyExecutePacket(value uint8, unsigned bool) []byte {
	data := make([]byte, 10)
	copy(data, []byte{0, 1, 0, 0, 0, 0, 1, byte(defines.MYSQL_TYPE_TINY), 0})
	if unsigned {
		data[8] = 0x80
	}
	data[9] = value
	return data
}

func buildLongLongExecutePacket(value uint64, unsigned bool) []byte {
	data := make([]byte, 17)
	copy(data, []byte{0, 1, 0, 0, 0, 0, 1, byte(defines.MYSQL_TYPE_LONGLONG), 0})
	if unsigned {
		data[8] = 0x80
	}
	binary.LittleEndian.PutUint64(data[9:], value)
	return data
}

func buildNullExecutePacket(tp defines.MysqlType) []byte {
	data := []byte{0, 1, 0, 0, 0, 1, 1, byte(tp), 0}
	return data
}

func buildPreparedSetExecutePacket(proto *MysqlProtocolImpl, nullBitmap byte, first uint32, second string) []byte {
	data := []byte{
		0, 0, 0, 0, 0, // cursor flags and iteration count
		nullBitmap,
		1, // new parameters bound
		byte(defines.MYSQL_TYPE_LONG), 0,
		byte(defines.MYSQL_TYPE_VAR_STRING), 0,
	}
	firstValue := make([]byte, 4)
	binary.LittleEndian.PutUint32(firstValue, first)
	data = append(data, firstValue...)
	if nullBitmap&(1<<1) == 0 {
		pos := len(data)
		data = append(data, make([]byte, len(second)+9)...)
		data = data[:proto.writeStringLenEnc(data, pos, second)]
	}
	return data
}

func TestPrepareStmtClearBinaryParamStateKeepsParamArea(t *testing.T) {
	ctx := context.TODO()
	proto, proc, prepareStmt := newBinaryPrepareProtocolTestCase(t, "select ?")

	firstPayload := strings.Repeat("a", 300)
	secondPayload := strings.Repeat("b", 300)

	require.NoError(t, proto.ParseExecuteData(ctx, proc, prepareStmt, buildStringExecutePacket(proto, defines.MYSQL_TYPE_VAR_STRING, firstPayload), 0))
	firstAreaLen := len(prepareStmt.params.GetArea())
	require.Greater(t, firstAreaLen, 0)

	params := prepareStmt.params
	prepareStmt.clearBinaryParamState(proc)
	require.Same(t, params, prepareStmt.params, "the storage stays with the statement")
	require.Zero(t, prepareStmt.params.Length())
	require.Empty(t, prepareStmt.params.GetArea(), "but not the execution's values")
	require.Empty(t, prepareStmt.getFromSendLongData)

	allocs := proc.Mp().Stats().NumAlloc.Load()
	require.NoError(t, proto.ParseExecuteData(ctx, proc, prepareStmt, buildStringExecutePacket(proto, defines.MYSQL_TYPE_VAR_STRING, secondPayload), 0))
	require.Equal(t, secondPayload, prepareStmt.params.GetStringAt(0))
	require.Equal(t, allocs, proc.Mp().Stats().NumAlloc.Load(), "the next execution reuses it")
	prepareStmt.Close()
	require.Nil(t, prepareStmt.params)
}

func TestParseExecuteDataRejectsTruncatedNewParamBoundFlag(t *testing.T) {
	ctx := context.TODO()
	proto, proc, prepareStmt := newBinaryPrepareProtocolTestCase(t, "select ?")

	testData := []byte{0, 0, 0, 0, 0, 0}

	var err error
	require.NotPanics(t, func() {
		err = proto.ParseExecuteData(ctx, proc, prepareStmt, testData, 0)
	})
	require.Error(t, err)
}

func TestParseSendLongDataAppendsRepeatedChunks(t *testing.T) {
	ctx := context.TODO()
	proto, proc, prepareStmt := newBinaryPrepareProtocolTestCase(t, "select ?")
	defer prepareStmt.clearBinaryParamState(proc)

	firstChunk := append(make([]byte, 2), []byte("hello ")...)
	secondChunk := append(make([]byte, 2), []byte("world")...)

	require.NoError(t, proto.ParseSendLongData(ctx, proc, prepareStmt, firstChunk, 0))
	require.NoError(t, proto.ParseSendLongData(ctx, proc, prepareStmt, secondChunk, 0))
	require.Nil(t, prepareStmt.params)
	require.Equal(t, "hello world", string(prepareStmt.longDataBuffers[0]))
	_, ok := prepareStmt.getFromSendLongData[0]
	require.True(t, ok)
	require.NoError(t, proto.ParseExecuteData(ctx, proc, prepareStmt,
		buildLongDataExecutePacket(defines.MYSQL_TYPE_VAR_STRING), 0))
	require.Equal(t, "hello world", prepareStmt.params.GetStringAt(0))
	require.Empty(t, prepareStmt.longDataBuffers)
}

func buildLongDataExecutePacket(paramTypes ...defines.MysqlType) []byte {
	// Cursor flag, iteration count, NULL bitmap, new-bound flag, and types.
	// Streamed parameters have no inline values in COM_STMT_EXECUTE.
	data := make([]byte, 0, 6+((len(paramTypes)+7)>>3)+2*len(paramTypes))
	data = append(data, 0, 1, 0, 0, 0)
	data = append(data, make([]byte, (len(paramTypes)+7)>>3)...)
	data = append(data, 1)
	for _, tp := range paramTypes {
		data = append(data, byte(tp), 0)
	}
	return data
}

func TestParseSendLongDataInitializesTrackingMap(t *testing.T) {
	ctx := context.TODO()
	proto, proc, prepareStmt := newBinaryPrepareProtocolTestCase(t, "select ?")
	defer prepareStmt.clearBinaryParamState(proc)
	prepareStmt.getFromSendLongData = nil

	chunk := append(make([]byte, 2), []byte("hello")...)
	require.NoError(t, proto.ParseSendLongData(ctx, proc, prepareStmt, chunk, 0))
	require.Nil(t, prepareStmt.params)
	require.Equal(t, "hello", string(prepareStmt.longDataBuffers[0]))
	_, ok := prepareStmt.getFromSendLongData[0]
	require.True(t, ok)
}

func TestParseSendLongDataKeepsOneBoundedBuffer(t *testing.T) {
	ctx := context.Background()
	proto, proc, stmt := newBinaryPrepareProtocolTestCase(t, "select ?")
	defer stmt.clearBinaryParamState(proc)
	baseline := proc.Mp().CurrNB()
	chunk := bytes.Repeat([]byte{'x'}, 16<<10)
	packet := append(make([]byte, 2), chunk...)
	for i := 0; i < 64; i++ {
		require.NoError(t, proto.ParseSendLongData(ctx, proc, stmt, packet, 0))
	}
	require.Nil(t, stmt.params, "SEND_LONG_DATA must not retain vector prefixes")
	require.Len(t, stmt.longDataBuffers[0], 1<<20)
	require.LessOrEqual(t, cap(stmt.longDataBuffers[0]), 2<<20)
	require.LessOrEqual(t, proc.Mp().CurrNB()-baseline, int64(3<<20))
	copy(packet[2:], bytes.Repeat([]byte{'y'}, len(chunk)))
	require.Equal(t, byte('x'), stmt.longDataBuffers[0][0], "receive buffer must not be borrowed")

	require.NoError(t, proto.ParseExecuteData(ctx, proc, stmt,
		buildLongDataExecutePacket(defines.MYSQL_TYPE_VAR_STRING), 0))
	require.Len(t, stmt.params.GetBytesAt(0), 1<<20)
	require.Equal(t, byte('x'), stmt.params.GetBytesAt(0)[0])
	require.Empty(t, stmt.longDataBuffers)
}

func TestParseSendLongDataEmptyOverridesExecuteNull(t *testing.T) {
	ctx := context.Background()
	proto, proc, stmt := newBinaryPrepareProtocolTestCase(t, "select ?")
	defer stmt.clearBinaryParamState(proc)
	require.NoError(t, proto.ParseSendLongData(ctx, proc, stmt, make([]byte, 2), 0))
	require.True(t, stmt.hasPendingLongData())
	require.NoError(t, proto.ParseExecuteData(ctx, proc, stmt,
		buildNullExecutePacket(defines.MYSQL_TYPE_VAR_STRING), 0))
	require.False(t, stmt.params.GetNulls().Contains(0))
	require.Equal(t, "", stmt.params.GetStringAt(0))
}

func TestParseSendLongDataEnforcesCumulativePacketLimit(t *testing.T) {
	ctx := context.Background()
	proto, proc, stmt := newBinaryPrepareProtocolTestCase(t, "select ?")
	defer stmt.clearBinaryParamState(proc)
	proto.GetSession().sesSysVars = &SystemVariables{
		mp: map[string]interface{}{"max_allowed_packet": int64(1024)},
	}
	packet := append(make([]byte, 2), bytes.Repeat([]byte{'x'}, 600)...)
	require.NoError(t, proto.ParseSendLongData(ctx, proc, stmt, packet, 0))
	require.ErrorContains(t, proto.ParseSendLongData(ctx, proc, stmt, packet, 0), "max_allowed_packet")
	require.Len(t, stmt.longDataBuffers[0], 600)
	stmt.resetBinaryParamState()
	require.Empty(t, stmt.longDataBuffers)
	require.False(t, stmt.hasPendingLongData())
}

func TestParseSendLongDataInterleavedParametersAndReset(t *testing.T) {
	ctx := context.Background()
	proto, proc, stmt := newBinaryPrepareProtocolTestCase(t, "select ?, ?")
	defer stmt.clearBinaryParamState(proc)
	baseline := proc.Mp().CurrNB()
	packet := func(index byte, value []byte) []byte {
		return append([]byte{index, 0}, value...)
	}
	require.NoError(t, proto.ParseSendLongData(ctx, proc, stmt, packet(0, []byte("a")), 0))
	require.NoError(t, proto.ParseSendLongData(ctx, proc, stmt, packet(1, []byte{0, 0xff}), 0))
	require.NoError(t, proto.ParseSendLongData(ctx, proc, stmt, packet(0, []byte("b")), 0))
	require.NoError(t, proto.ParseExecuteData(ctx, proc, stmt,
		buildLongDataExecutePacket(defines.MYSQL_TYPE_VAR_STRING, defines.MYSQL_TYPE_BLOB), 0))
	require.Equal(t, []byte("ab"), stmt.params.GetBytesAt(0))
	require.Equal(t, []byte{0, 0xff}, stmt.params.GetBytesAt(1))
	require.Empty(t, stmt.longDataBuffers)

	stmt.resetBinaryParamState()
	require.Nil(t, stmt.params)
	require.False(t, stmt.hasPendingLongData())
	require.Equal(t, baseline, proc.Mp().CurrNB())
}

func TestPrepareStmtCloseReleasesPendingLongData(t *testing.T) {
	ctx := context.Background()
	proto, proc, stmt := newBinaryPrepareProtocolTestCase(t, "select ?")
	baseline := proc.Mp().CurrNB()
	packet := append(make([]byte, 2), bytes.Repeat([]byte{'x'}, 1<<20)...)
	require.NoError(t, proto.ParseSendLongData(ctx, proc, stmt, packet, 0))
	require.Greater(t, proc.Mp().CurrNB(), baseline)
	stmt.Close()
	require.Equal(t, baseline, proc.Mp().CurrNB())
	require.False(t, stmt.hasPendingLongData())
}

func Test_resultset(t *testing.T) {
	ctx := context.TODO()
	convey.Convey("send result set batch row succ", t, func() {
		sv, err := getSystemVariables("test/system_vars_config.toml")
		if err != nil {
			t.Error(err)
		}
		pu := config.NewParameterUnit(sv, nil, nil, nil)
		pu.SV.SkipCheckUser = true
		pu.SV.KillRountinesInterval = 0
		setSessionAlloc("", NewLeakCheckAllocator())
		setPu("", pu)
		ioses, err := NewIOSession(&testConn{}, pu, "")
		convey.ShouldBeNil(err)
		proto := NewMysqlClientProtocol("", 0, ioses, 1024, sv)

		ses := NewSession(ctx, "", proto, nil)
		proto.ses = ses

		res := make9ColumnsResultSet()

		err = proto.SendResultSetTextBatchRow(res, uint64(len(res.Data)))
		convey.So(err, convey.ShouldBeNil)
	})

	convey.Convey("send result set batch row speedup succ", t, func() {
		sv, err := getSystemVariables("test/system_vars_config.toml")
		if err != nil {
			t.Error(err)
		}
		pu := config.NewParameterUnit(sv, nil, nil, nil)
		pu.SV.SkipCheckUser = true
		pu.SV.KillRountinesInterval = 0
		setPu("", pu)
		ioses, err := NewIOSession(&testConn{}, pu, "")
		convey.ShouldBeNil(err)
		proto := NewMysqlClientProtocol("", 0, ioses, 1024, sv)

		ses := NewSession(ctx, "", proto, nil)
		proto.ses = ses

		res := make9ColumnsResultSet()

		err = proto.WriteResultSetRow(res, uint64(len(res.Data)))
		convey.So(err, convey.ShouldBeNil)
	})

	convey.Convey("send result set succ", t, func() {
		sv, err := getSystemVariables("test/system_vars_config.toml")
		if err != nil {
			t.Error(err)
		}
		pu := config.NewParameterUnit(sv, nil, nil, nil)
		pu.SV.SkipCheckUser = true
		pu.SV.KillRountinesInterval = 0
		setPu("", pu)
		ioses, err := NewIOSession(&testConn{}, pu, "")
		convey.ShouldBeNil(err)
		proto := NewMysqlClientProtocol("", 0, ioses, 1024, sv)

		ses := NewSession(ctx, "", proto, nil)
		proto.ses = ses

		res := make9ColumnsResultSet()

		err = proto.sendResultSet(ctx, res, int(COM_QUERY), 0, 0)
		convey.So(err, convey.ShouldBeNil)

		err = proto.SendResultSetTextRow(res, 0)
		convey.So(err, convey.ShouldBeNil)
	})

	convey.Convey("send binary result set succ", t, func() {
		sv, err := getSystemVariables("test/system_vars_config.toml")
		if err != nil {
			t.Error(err)
		}
		pu := config.NewParameterUnit(sv, nil, nil, nil)
		pu.SV.SkipCheckUser = true
		pu.SV.KillRountinesInterval = 0
		setPu("", pu)
		ioses, err := NewIOSession(&testConn{}, pu, "")
		convey.ShouldBeNil(err)
		proto := NewMysqlClientProtocol("", 0, ioses, 1024, sv)

		ses := NewSession(ctx, "", proto, nil)
		ses.cmd = COM_STMT_EXECUTE
		proto.ses = ses

		res := make9ColumnsResultSet()

		err = proto.WriteResultSetRow(res, 0)
		convey.So(err, convey.ShouldBeNil)
	})
}

func TestMysqlProtocolWriteUsesLogicalBatchRowCount(t *testing.T) {
	for _, test := range []struct {
		name string
		cmd  CommandType
	}{
		{name: "text protocol", cmd: COM_QUERY},
		{name: "binary protocol", cmd: COM_STMT_EXECUTE},
	} {
		t.Run(test.name, func(t *testing.T) {
			sv, err := getSystemVariables("test/system_vars_config.toml")
			require.NoError(t, err)
			pu := config.NewParameterUnit(sv, nil, nil, nil)
			pu.SV.SkipCheckUser = true
			pu.SV.KillRountinesInterval = 0
			setSessionAlloc("", NewLeakCheckAllocator())
			setPu("", pu)

			ioses, err := NewIOSession(&testConn{}, pu, "")
			require.NoError(t, err)
			proto := NewMysqlClientProtocol("", 0, ioses, 1024, sv)
			t.Cleanup(proto.Close)

			ses := NewSession(context.Background(), "", proto, nil)
			ses.SetCmd(test.cmd)
			proto.ses = ses
			mrs := &MysqlResultSet{}
			for _, name := range []string{"projection_value", "total"} {
				column := &MysqlColumn{}
				column.SetName(name)
				column.SetColumnType(defines.MYSQL_TYPE_LONGLONG)
				mrs.AddColumn(column)
			}
			ses.SetMysqlResultSet(mrs)

			mp := mpool.MustNewZero()
			constant, err := vector.NewConstFixed(
				types.T_int64.ToType(), int64(7), 1, mp,
			)
			require.NoError(t, err)
			totals := vector.NewVec(types.T_int64.ToType(), mp)
			for _, value := range []int64{10, 20, 30} {
				require.NoError(t, vector.AppendFixed(totals, value, false, mp))
			}
			bat := batch.NewWithSize(2)
			bat.SetVector(0, constant)
			bat.SetVector(1, totals)
			bat.SetRowCount(3)
			t.Cleanup(func() {
				bat.Clean(mp)
				require.Zero(t, mp.CurrNB())
			})

			execCtx := &ExecCtx{
				reqCtx: context.Background(),
				ses:    ses,
			}
			err = getDataFromPipeline(ses, execCtx, bat, nil)
			require.NoError(t, err)
			require.Equal(t, bat.RowCount(), proto.tcpConn.packetInBuf)
			require.Equal(t, int64(bat.RowCount()), ses.sentRows.Load())
		})
	}
}

func TestDatetimeExactSecondWireRowsKeepDeclaredScale(t *testing.T) {
	for _, tc := range []struct {
		name string
		cmd  CommandType
		want [][]byte
	}{
		{
			name: "text", cmd: COM_QUERY,
			want: [][]byte{
				[]byte("\x1a2024-01-15 10:20:30.000000"),
				[]byte("\x1a0000-00-00 00:00:00.000000"),
			},
		},
		{
			name: "binary", cmd: COM_STMT_EXECUTE,
			want: [][]byte{
				{0, 0, 7, 0xe8, 0x07, 1, 15, 10, 20, 30},
				{0, 0, 0},
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			sv, err := getSystemVariables("test/system_vars_config.toml")
			require.NoError(t, err)
			pu := config.NewParameterUnit(sv, nil, nil, nil)
			raw := &testConn{}
			allocator := NewLeakCheckAllocator()
			t.Cleanup(func() { require.True(t, allocator.CheckBalance()) })
			ioses, err := NewIOSessionWithOptions(raw, pu, "", WithIOSessionAllocator(allocator))
			require.NoError(t, err)
			t.Cleanup(func() { require.NoError(t, ioses.Close()) })
			proto := NewMysqlClientProtocol("", 0, ioses, 1024, sv)
			t.Cleanup(proto.Close)
			ses := &Session{}
			ses.SetCmd(tc.cmd)
			proto.ses = ses

			mrs := &MysqlResultSet{}
			column := &MysqlColumn{}
			column.SetName("dt6")
			column.SetColumnType(defines.MYSQL_TYPE_DATETIME)
			column.SetDecimal(6)
			mrs.AddColumn(column)

			mp := mpool.MustNewZero()
			bat := batch.NewWithSize(1)
			bat.Vecs[0] = vector.NewVec(types.New(types.T_datetime, 0, 6), mp)
			t.Cleanup(func() { bat.Clean(mp) })
			dt, err := types.ParseDatetime("2024-01-15 10:20:30", 6)
			require.NoError(t, err)
			require.NoError(t, vector.AppendFixed(bat.Vecs[0], dt, false, mp))
			require.NoError(t, vector.AppendFixed(bat.Vecs[0], types.ZeroDatetime, false, mp))
			bat.SetRowCount(2)
			colSlices := &ColumnSlices{
				ctx: context.Background(), dataSet: bat, colIdx2SliceIdx: []int{0},
				arrDatetime: [][]types.Datetime{vector.ToSliceNoTypeCheck2[types.Datetime](bat.Vecs[0])},
			}
			t.Cleanup(colSlices.Close)

			require.NoError(t, proto.WriteResultSetRow2(mrs, colSlices, 2))
			require.NoError(t, proto.tcpConn.Flush())
			require.Equal(t, tc.want, splitProtocolPackets(t, raw.data))
		})
	}
}

func TestMysqlProtocolWriteSendsLogicalConstNullRow(t *testing.T) {
	sv, err := getSystemVariables("test/system_vars_config.toml")
	require.NoError(t, err)
	pu := config.NewParameterUnit(sv, nil, nil, nil)
	pu.SV.SkipCheckUser = true
	pu.SV.KillRountinesInterval = 0
	setSessionAlloc("", NewLeakCheckAllocator())
	setPu("", pu)

	ioses, err := NewIOSession(&testConn{}, pu, "")
	require.NoError(t, err)
	proto := NewMysqlClientProtocol("", 0, ioses, 1024, sv)
	t.Cleanup(proto.Close)

	ses := NewSession(context.Background(), "", proto, nil)
	ses.SetCmd(COM_QUERY)
	proto.ses = ses
	mrs := &MysqlResultSet{}
	column := &MysqlColumn{}
	column.SetName("null_input")
	column.SetColumnType(defines.MYSQL_TYPE_VARCHAR)
	mrs.AddColumn(column)
	ses.SetMysqlResultSet(mrs)

	mp := mpool.MustNewZero()
	bat := batch.NewWithSize(1)
	bat.SetVector(0, vector.NewConstNull(types.T_varchar.ToType(), 0, mp))
	bat.SetRowCount(1)
	t.Cleanup(func() {
		bat.Clean(mp)
		require.Zero(t, mp.CurrNB())
	})

	execCtx := &ExecCtx{
		reqCtx: context.Background(),
		ses:    ses,
	}
	err = getDataFromPipeline(ses, execCtx, bat, nil)
	require.NoError(t, err)
	require.Equal(t, 1, proto.tcpConn.packetInBuf)
	require.Equal(t, int64(1), ses.sentRows.Load())
}

func TestSendResultSetPropagatesRowEncodingErrors(t *testing.T) {
	sv, err := getSystemVariables("test/system_vars_config.toml")
	require.NoError(t, err)
	pu := config.NewParameterUnit(sv, nil, nil, nil)
	pu.SV.SkipCheckUser = true
	pu.SV.KillRountinesInterval = 0
	setSessionAlloc("", NewLeakCheckAllocator())
	setPu("", pu)

	for _, cmd := range []CommandType{COM_QUERY, COM_STMT_EXECUTE} {
		t.Run(cmd.String(), func(t *testing.T) {
			conn := &prepareResponseCaptureConn{}
			ioses, err := NewIOSession(conn, pu, "")
			require.NoError(t, err)
			proto := NewMysqlClientProtocol("", 0, ioses, 1024, sv)
			proto.SetSession(&Session{feSessionImpl: feSessionImpl{txnHandler: &TxnHandler{}}})

			mrs := &MysqlResultSet{}
			column := new(MysqlColumn)
			column.SetName("unsupported")
			column.SetColumnType(defines.MYSQL_TYPE_INVALID)
			mrs.AddColumn(column)
			mrs.AddRow([]any{"value"})

			err = proto.sendResultSet(context.Background(), mrs, int(cmd), 0, 0)
			require.Error(t, err)
			packets := splitProtocolPackets(t, conn.writes)
			require.NotEmpty(t, packets)
			require.Equal(t, byte(defines.ErrHeader), packets[len(packets)-1][0])
		})
	}
}

func Test_send_packet(t *testing.T) {
	convey.Convey("send err packet", t, func() {
		sv, err := getSystemVariables("test/system_vars_config.toml")
		if err != nil {
			t.Error(err)
		}
		pu := config.NewParameterUnit(sv, nil, nil, nil)
		pu.SV.SkipCheckUser = true
		pu.SV.KillRountinesInterval = 0
		setPu("", pu)
		ioses, err := NewIOSession(&testConn{}, pu, "")
		convey.ShouldBeNil(err)
		proto := NewMysqlClientProtocol("", 0, ioses, 1024, sv)

		err = proto.sendErrPacket(1, "fake state", "fake error")
		convey.So(err, convey.ShouldBeNil)
	})
	convey.Convey("send eof packet", t, func() {
		sv, err := getSystemVariables("test/system_vars_config.toml")
		if err != nil {
			t.Error(err)
		}
		pu := config.NewParameterUnit(sv, nil, nil, nil)
		pu.SV.SkipCheckUser = true
		pu.SV.KillRountinesInterval = 0
		setPu("", pu)
		ioses, err := NewIOSession(&testConn{}, pu, "")
		convey.ShouldBeNil(err)
		proto := NewMysqlClientProtocol("", 0, ioses, 1024, sv)

		err = proto.sendEOFPacket(1, 0)
		convey.So(err, convey.ShouldBeNil)

		err = proto.SendEOFPacketIf(1, 0)
		convey.So(err, convey.ShouldBeNil)

		err = proto.sendEOFOrOkPacket(1, 0)
		convey.So(err, convey.ShouldBeNil)
	})
}

func TestParseChangeUserRequest(t *testing.T) {
	t.Run("protocol 41 secure auth plugin and attributes", func(t *testing.T) {
		proto := &MysqlProtocolImpl{
			io: gIO,
			capability: CLIENT_PROTOCOL_41 | CLIENT_SECURE_CONNECTION |
				CLIENT_PLUGIN_AUTH | CLIENT_CONNECT_ATTRS,
		}
		payload := append([]byte("tenant:user\x00"), byte(4))
		payload = append(payload, 1, 2, 3, 4)
		payload = append(payload, []byte("db1\x00")...)
		payload = append(payload, byte(Utf8mb4CollationID), 0)
		payload = append(payload, []byte(AuthNativePassword+"\x00")...)
		// length-encoded block: "k" => "value"
		payload = append(payload, 8, 1, 'k', 5, 'v', 'a', 'l', 'u', 'e')

		req, err := proto.parseChangeUserRequest(context.Background(), payload)
		require.NoError(t, err)
		require.Equal(t, "tenant:user", req.username)
		require.Equal(t, []byte{1, 2, 3, 4}, req.authResponse)
		require.Equal(t, "db1", req.database)
		require.True(t, req.hasCollation)
		require.Equal(t, int(Utf8mb4CollationID), req.collationID)
		require.Equal(t, AuthNativePassword, req.clientPluginName)
		require.Equal(t, map[string]string{"k": "value"}, req.connectAttrs)
	})

	t.Run("legacy nul terminated auth", func(t *testing.T) {
		proto := &MysqlProtocolImpl{io: gIO}
		req, err := proto.parseChangeUserRequest(
			context.Background(), []byte("user\x00password-token\x00db2\x00"),
		)
		require.NoError(t, err)
		require.Equal(t, "user", req.username)
		require.Equal(t, []byte("password-token"), req.authResponse)
		require.Equal(t, "db2", req.database)
		require.False(t, req.hasCollation)
	})

	t.Run("reject malformed fields", func(t *testing.T) {
		tests := []struct {
			name       string
			capability uint32
			payload    []byte
		}{
			{name: "username", payload: []byte("user")},
			{name: "secure auth length", capability: CLIENT_SECURE_CONNECTION, payload: []byte("user\x00")},
			{name: "secure auth body", capability: CLIENT_SECURE_CONNECTION, payload: []byte{'u', 0, 2, 1}},
			{name: "database", capability: CLIENT_SECURE_CONNECTION, payload: []byte{'u', 0, 0, 'd'}},
			{name: "collation", capability: CLIENT_SECURE_CONNECTION | CLIENT_PROTOCOL_41, payload: []byte{'u', 0, 0, 0, 0xff, 0xff}},
			{name: "attributes", capability: CLIENT_SECURE_CONNECTION | CLIENT_CONNECT_ATTRS, payload: []byte{'u', 0, 0, 0, 4, 1, 'k'}},
			{name: "trailing", capability: CLIENT_SECURE_CONNECTION, payload: []byte{'u', 0, 0, 0, 1}},
		}
		for _, test := range tests {
			t.Run(test.name, func(t *testing.T) {
				proto := &MysqlProtocolImpl{io: gIO, capability: test.capability}
				_, err := proto.parseChangeUserRequest(context.Background(), test.payload)
				require.Error(t, err)
			})
		}
	})
}

func Test_analyse320resp(t *testing.T) {

	convey.Convey("analyse 320 resp succ", t, func() {
		sv, err := getSystemVariables("test/system_vars_config.toml")
		if err != nil {
			t.Error(err)
		}
		pu := config.NewParameterUnit(sv, nil, nil, nil)
		pu.SV.SkipCheckUser = true
		pu.SV.KillRountinesInterval = 0
		setPu("", pu)
		ioses, err := NewIOSession(&testConn{}, pu, "")
		convey.ShouldBeNil(err)
		proto := NewMysqlClientProtocol("", 0, ioses, 1024, sv)

		var cap uint16 = 0
		cap |= uint16(CLIENT_CONNECT_WITH_DB)
		var header [2]byte
		proto.io.WriteUint16(header[:], 0, cap)
		username := "abc"
		authResp := []byte{0x1, 0x2, 0x3, 0x4}
		dbName := "T"
		data := make([]byte, 0, len(header)+3+len(username)+1+len(authResp)+1+len(dbName)+1)
		//int<2>             capabilities flags, CLIENT_PROTOCOL_41 never set
		data = append(data, header[:]...)
		//int<3>             max-packet size
		data = append(data, 0xff, 0xff, 0xff)
		//string[NUL]        username
		data = append(data, []byte(username)...)
		data = append(data, 0x0)
		//auth response
		data = append(data, authResp...)
		data = append(data, 0x0)
		//database
		data = append(data, []byte(dbName)...)
		data = append(data, 0x0)

		ok, resp320, err := proto.analyseHandshakeResponse320(context.TODO(), data)
		convey.So(err, convey.ShouldBeNil)
		convey.So(ok, convey.ShouldBeTrue)

		convey.So(resp320.username, convey.ShouldEqual, username)
		convey.So(bytes.Equal(resp320.authResponse, authResp), convey.ShouldBeTrue)
		convey.So(resp320.database, convey.ShouldEqual, dbName)
	})

	convey.Convey("analyse 320 resp failed", t, func() {
		sv, err := getSystemVariables("test/system_vars_config.toml")
		if err != nil {
			t.Error(err)
		}
		pu := config.NewParameterUnit(sv, nil, nil, nil)
		pu.SV.SkipCheckUser = true
		pu.SV.KillRountinesInterval = 0
		setPu("", pu)
		ioses, err := NewIOSession(&testConn{}, pu, "")
		convey.ShouldBeNil(err)
		proto := NewMysqlClientProtocol("", 0, ioses, 1024, sv)

		type kase struct {
			data []byte
			res  bool
		}

		kases := []kase{
			{data: []byte{0}, res: false},
			{data: []byte{0, 0, 0, 0}, res: false},
			{data: []byte{0, 0, 1, 2, 3}, res: false},
			{data: []byte{0, 0, 1, 2, 3, 'a', 0}, res: true},
			{data: []byte{0, 0, 1, 2, 3, 'a', 0, 1, 2, 3}, res: true},
			{data: []byte{uint8(CLIENT_CONNECT_WITH_DB), 0, 1, 2, 3, 'a', 0}, res: false},
			{data: []byte{uint8(CLIENT_CONNECT_WITH_DB), 0, 1, 2, 3, 'a', 0, 'b', 'c'}, res: false},
			{data: []byte{uint8(CLIENT_CONNECT_WITH_DB), 0, 1, 2, 3, 'a', 0, 'b', 'c', 0}, res: false},
			{data: []byte{uint8(CLIENT_CONNECT_WITH_DB), 0, 1, 2, 3, 'a', 0, 'b', 'c', 0, 'd', 'e'}, res: false},
			{data: []byte{uint8(CLIENT_CONNECT_WITH_DB), 0, 1, 2, 3, 'a', 0, 'b', 'c', 0, 'd', 'e', 0}, res: true},
		}

		for _, c := range kases {
			ok, _, _ := proto.analyseHandshakeResponse320(context.TODO(), c.data)
			convey.So(ok, convey.ShouldEqual, c.res)
		}
	})
}

func Test_analyse41resp(t *testing.T) {
	tConn := &testConn{}
	pkts := []*Packet{{Length: 5, Payload: []byte("hello"), SequenceID: 1},
		{Length: 5, Payload: []byte("world"), SequenceID: 2},
		{Length: 0, Payload: []byte(""), SequenceID: 3}}
	writeExceptResult(tConn, pkts)
	convey.Convey("analyse 41 resp succ", t, func() {
		sv, err := getSystemVariables("test/system_vars_config.toml")
		if err != nil {
			t.Error(err)
		}
		pu := config.NewParameterUnit(sv, nil, nil, nil)
		pu.SV.SkipCheckUser = true
		pu.SV.KillRountinesInterval = 0
		setPu("", pu)
		ioses, err := NewIOSession(tConn, pu, "")
		convey.ShouldBeNil(err)
		proto := NewMysqlClientProtocol("", 0, ioses, 1024, sv)

		data := make([]byte, 0, 36)
		var cap uint32 = 0
		cap |= CLIENT_PROTOCOL_41 | CLIENT_CONNECT_WITH_DB
		var header [4]byte
		proto.io.WriteUint32(header[:], 0, cap)
		//int<4>             capabilities flags of the client, CLIENT_PROTOCOL_41 always set
		data = append(data, header[:]...)
		//int<4>             max-packet size
		data = append(data, 0xff, 0xff, 0xff, 0xff)
		//int<1>             character set
		data = append(data, 0x1)
		//string[23]         reserved (all [0])
		data = append(data, make([]byte, 23)...)
		//string[NUL]        username
		username := "abc"
		data = append(data, []byte(username)...)
		data = append(data, 0x0)
		//auth response
		authResp := []byte{0x1, 0x2, 0x3, 0x4}
		data = append(data, authResp...)
		data = append(data, 0x0)
		//database
		dbName := "T"
		data = append(data, []byte(dbName)...)
		data = append(data, 0x0)

		ok, resp41, err := proto.analyseHandshakeResponse41(context.TODO(), data)
		convey.So(err, convey.ShouldBeNil)
		convey.So(ok, convey.ShouldBeTrue)

		convey.So(resp41.username, convey.ShouldEqual, username)
		convey.So(bytes.Equal(resp41.authResponse, authResp), convey.ShouldBeTrue)
		convey.So(resp41.database, convey.ShouldEqual, dbName)
	})

	convey.Convey("analyse 41 resp failed", t, func() {
		sv, err := getSystemVariables("test/system_vars_config.toml")
		if err != nil {
			t.Error(err)
		}
		pu := config.NewParameterUnit(sv, nil, nil, nil)
		pu.SV.SkipCheckUser = true
		pu.SV.KillRountinesInterval = 0
		setPu("", pu)
		ioses, err := NewIOSession(tConn, pu, "")
		convey.ShouldBeNil(err)
		proto := NewMysqlClientProtocol("", 0, ioses, 1024, sv)

		type kase struct {
			data []byte
			res  bool
		}

		var cap uint32 = 0
		cap |= CLIENT_PROTOCOL_41 | CLIENT_CONNECT_WITH_DB | CLIENT_PLUGIN_AUTH
		var header [4]byte
		proto.io.WriteUint32(header[:], 0, cap)

		kases := []kase{
			{data: []byte{0}, res: false},
			{data: []byte{0, 0, 0, 0}, res: false},
			{data: append(header[:], []byte{
				0, 0, 0,
			}...), res: false},
			{data: append(header[:], []byte{
				0, 0, 0, 0,
			}...), res: false},
			{data: append(header[:], []byte{
				0, 0, 0, 0,
				0,
				0, 0, 0,
			}...), res: false},
			{data: append(header[:], []byte{
				0, 0, 0, 0,
				0,
				0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0,
			}...), res: false},
			{data: append(header[:], []byte{
				0, 0, 0, 0,
				0,
				0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0,
				'a', 'b', 'c',
			}...), res: false},
			{data: append(header[:], []byte{
				0, 0, 0, 0,
				0,
				0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0,
				'a', 'b', 'c', 0,
				'd', 'e', 'f',
			}...), res: false},
			{data: append(header[:], []byte{
				0, 0, 0, 0,
				0,
				0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0,
				'a', 'b', 'c', 0,
				'd', 'e', 'f', 0,
				'T',
			}...), res: false},
			{data: append(header[:], []byte{
				0, 0, 0, 0,
				0,
				0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0,
				'a', 'b', 'c', 0,
				'd', 'e', 'f', 0,
				'T', 0,
				'm', 'y', 's',
			}...), res: false},
			{data: append(header[:], []byte{
				0, 0, 0, 0,
				0,
				0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0,
				'a', 'b', 'c', 0,
				'd', 'e', 'f', 0,
				'T', 0,
				'm', 'y', 's', 'q', 'l', '_', 'n', 'a', 't', 'i', 'v', 'e', '_', 'p', 'a', 's', 's', 'w', 'o', 'r', 'x', 0,
			}...), res: true},
			{data: append(header[:], []byte{
				0, 0, 0, 0,
				0,
				0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0,
				'a', 'b', 'c', 0,
				'd', 'e', 'f', 0,
				'T', 0,
				'm', 'y', 's', 'q', 'l', '_', 'n', 'a', 't', 'i', 'v', 'e', '_', 'p', 'a', 's', 's', 'w', 'o', 'r', 'd', 0,
			}...), res: true},
		}

		for _, c := range kases {
			ok, _, _ := proto.analyseHandshakeResponse41(context.TODO(), c.data)
			convey.So(ok, convey.ShouldEqual, c.res)
		}
	})
}

func Test_handleHandshake(t *testing.T) {
	ctx := context.TODO()
	convey.Convey("handleHandshake succ", t, func() {
		sv, err := getSystemVariables("test/system_vars_config.toml")
		if err != nil {
			t.Error(err)
		}
		pu := config.NewParameterUnit(sv, nil, nil, nil)
		pu.SV.SkipCheckUser = true
		pu.SV.KillRountinesInterval = 0
		setPu("", pu)
		ioses, err := NewIOSession(&testConn{}, pu, "")
		convey.ShouldBeNil(err)
		var IO IOPackageImpl
		var SV = &config.FrontendParameters{}
		SV.SkipCheckUser = true
		mp := &MysqlProtocolImpl{SV: SV}
		mp.io = &IO
		mp.tcpConn = ioses
		payload := append(make([]byte, 0, 6), 'a')
		_, err = mp.HandleHandshake(ctx, payload)
		convey.So(err, convey.ShouldNotBeNil)

		payload = append(payload, []byte{'b', 'c'}...)
		_, err = mp.HandleHandshake(ctx, payload)
		convey.So(err, convey.ShouldNotBeNil)

		payload = append(payload, []byte{'c', 'd', 0}...)
		_, err = mp.HandleHandshake(ctx, payload)
		convey.So(err, convey.ShouldBeNil)
	})
}

func Test_handleHandshake_Recover(t *testing.T) {
	f := fuzz.New()
	count := 10000
	maxLen := 0

	ctx := context.TODO()
	sv, err := getSystemVariables("test/system_vars_config.toml")
	if err != nil {
		t.Error(err)
	}
	pu := config.NewParameterUnit(sv, nil, nil, nil)
	pu.SV.SkipCheckUser = true
	pu.SV.KillRountinesInterval = 0
	setPu("", pu)
	ioses, err := NewIOSession(&testConn{}, pu, "")
	if err != nil {
		t.Error(err)
	}
	convey.Convey("handleHandshake succ", t, func() {
		var IO IOPackageImpl
		var SV = &config.FrontendParameters{}
		SV.SkipCheckUser = true
		mp := &MysqlProtocolImpl{SV: SV}
		mp.io = &IO
		mp.tcpConn = ioses
		var payload []byte
		for i := 0; i < count; i++ {
			f.Fuzz(&payload)
			_, _ = mp.HandleHandshake(ctx, payload)
			maxLen = Max(maxLen, len(payload))
		}
		maxLen = 0
		var payload2 string
		for i := 0; i < count; i++ {
			f.Fuzz(&payload2)
			_, _ = mp.HandleHandshake(ctx, []byte(payload2))
			maxLen = Max(maxLen, len(payload2))
		}
	})
}

func TestMysqlProtocolAuthenticateRequiresSessionState(t *testing.T) {
	proto := &MysqlProtocolImpl{}
	require.ErrorContains(t, proto.Authenticate(t.Context()), "cannot authenticate without a session")

	proto = &MysqlProtocolImpl{ses: &Session{}}
	require.ErrorContains(t, proto.Authenticate(t.Context()), "cannot authenticate without a transaction handler")
}

func TestMysqlProtocolImpl_Close(t *testing.T) {
	sv, err := getSystemVariables("test/system_vars_config.toml")
	if err != nil {
		t.Error(err)
	}
	pu := config.NewParameterUnit(sv, nil, nil, nil)
	pu.SV.SkipCheckUser = true
	pu.SV.KillRountinesInterval = 0
	setPu("", pu)
	ioses, err := NewIOSession(&testConn{}, pu, "")
	convey.ShouldBeNil(err)
	proto := NewMysqlClientProtocol("", 0, ioses, 1024, sv)
	proto.Close()
	assert.Nil(t, proto.GetSalt())
	assert.Nil(t, proto.strconvBuffer)
	assert.Nil(t, proto.lenEncBuffer)
	assert.Nil(t, proto.binaryNullBuffer)
}

func TestMysqlProtocolImpl_Disconnect(t *testing.T) {
	sv, err := getSystemVariables("test/system_vars_config.toml")
	if err != nil {
		t.Error(err)
	}
	pu := config.NewParameterUnit(sv, nil, nil, nil)
	pu.SV.SkipCheckUser = true
	pu.SV.KillRountinesInterval = 0
	setPu("", pu)
	setSessionAlloc("", NewLeakCheckAllocator())

	// Test with valid connection
	tConn := &testConn{}
	ioses, err := NewIOSession(tConn, pu, "")
	assert.Nil(t, err)
	proto := NewMysqlClientProtocol("", 0, ioses, 1024, sv)
	err = proto.Disconnect()
	assert.Nil(t, err)

	// Test with nil tcpConn
	proto2 := &MysqlProtocolImpl{tcpConn: nil}
	err = proto2.Disconnect()
	assert.Nil(t, err)
}

var _ MysqlRrWr = &testMysqlWriter{}

// testMysqlWriter works for the background transaction that does not use the network protocol.
type testMysqlWriter struct {
	username              string
	database              string
	ioses                 *Conn
	mod                   int
	makeColumnDefDataFunc func(context.Context, []*planPb.ColDef) ([][]byte, error)
	writeEOFOrOKFunc      func(uint16, uint16) error
}

func (fp *testMysqlWriter) WriteResultSetRow2(mrs *MysqlResultSet, colSlices *ColumnSlices, count uint64) error {
	//TODO implement me
	panic("implement me")
}

func (fp *testMysqlWriter) FreeLoadLocal() {

}

func (fp *testMysqlWriter) GetStr(PropertyID) string {
	return ""
}
func (fp *testMysqlWriter) SetStr(PropertyID, string) {}
func (fp *testMysqlWriter) SetU32(PropertyID, uint32) {}
func (fp *testMysqlWriter) GetU32(PropertyID) uint32 {
	return 0
}
func (fp *testMysqlWriter) SetU8(PropertyID, uint8) {}
func (fp *testMysqlWriter) GetU8(PropertyID) uint8 {
	return 0
}
func (fp *testMysqlWriter) SetBool(PropertyID, bool) {}
func (fp *testMysqlWriter) GetBool(PropertyID) bool {
	return false
}

func (fp *testMysqlWriter) Write(ctx *ExecCtx, crs *perfcounter.CounterSet, batch *batch.Batch) error {
	//TODO implement me
	panic("implement me")
}

func (fp *testMysqlWriter) WriteHandshake() error {
	//TODO implement me
	panic("implement me")
}

func (fp *testMysqlWriter) WriteOK(affectedRows, lastInsertId uint64, status, warnings uint16, message string) error {
	//TODO implement me
	panic("implement me")
}

func (fp *testMysqlWriter) WriteOKtWithEOF(affectedRows, lastInsertId uint64, status, warnings uint16, message string) error {
	//TODO implement me
	panic("implement me")
}

func (fp *testMysqlWriter) WriteEOF(warnings, status uint16) error {
	//TODO implement me
	panic("implement me")
}

func (fp *testMysqlWriter) WriteEOFIF(warnings uint16, status uint16) error {
	//TODO implement me
	panic("implement me")
}

func (fp *testMysqlWriter) WriteEOFIFAndNoFlush(warnings uint16, status uint16) error {
	//TODO implement me
	panic("implement me")
}

func (fp *testMysqlWriter) WriteEOFOrOK(warnings uint16, status uint16) error {
	if fp.writeEOFOrOKFunc != nil {
		return fp.writeEOFOrOKFunc(warnings, status)
	}
	//TODO implement me
	panic("implement me")
}

func (fp *testMysqlWriter) WriteERR(errorCode uint16, sqlState, errorMessage string) error {
	if fp.mod == 1 {
		return moerr.NewInternalErrorNoCtx("writeErr returns err")
	}
	return nil
}

func (fp *testMysqlWriter) WriteLengthEncodedNumber(u uint64) error {
	//TODO implement me
	panic("implement me")
}

func (fp *testMysqlWriter) WriteColumnDef(ctx context.Context, column Column, i int) error {
	//TODO implement me
	panic("implement me")
}

func (fp *testMysqlWriter) WriteColumnDefBytes(payload []byte) error {
	//TODO implement me
	panic("implement me")
}

func (fp *testMysqlWriter) WriteRow() error {
	//TODO implement me
	panic("implement me")
}

func (fp *testMysqlWriter) WriteTextRow() error {
	//TODO implement me
	panic("implement me")
}

func (fp *testMysqlWriter) WriteBinaryRow() error {
	//TODO implement me
	panic("implement me")
}

func (fp *testMysqlWriter) WriteResponse(ctx context.Context, response *Response) error {
	//TODO implement me
	panic("implement me")
}

func (fp *testMysqlWriter) WritePrepareResponse(ctx context.Context, stmt *PrepareStmt) error {
	//TODO implement me
	panic("implement me")
}

func (fp *testMysqlWriter) Read() ([]byte, error) {
	return fp.ioses.Read()
}

func (fp *testMysqlWriter) ReadLoadLocalPacket() ([]byte, error) {
	return fp.ioses.ReadLoadLocalPacket()
}

func (fp *testMysqlWriter) Free(buf []byte) {
	fp.ioses.allocator.Free(buf)
}

func (fp *testMysqlWriter) UpdateCtx(ctx context.Context) {

}

func (fp *testMysqlWriter) GetCapability() uint32 {
	return DefaultCapability
}

func (fp *testMysqlWriter) SetCapability(uint32) {

}

func (fp *testMysqlWriter) IsTlsEstablished() bool {
	return true
}

func (fp *testMysqlWriter) SetTlsEstablished() {

}

func (fp *testMysqlWriter) HandleHandshake(ctx context.Context, payload []byte) (bool, error) {
	return false, nil
}

func (fp *testMysqlWriter) Authenticate(ctx context.Context) error {
	return nil
}

func (fp *testMysqlWriter) GetSequenceId() uint8 {
	return 0
}

func (fp *testMysqlWriter) SetSequenceID(value uint8) {
}

func (fp *testMysqlWriter) ParseSendLongData(ctx context.Context, proc *process.Process, stmt *PrepareStmt, data []byte, pos int) error {
	return nil
}

func (fp *testMysqlWriter) ParseExecuteData(ctx context.Context, proc *process.Process, stmt *PrepareStmt, data []byte, pos int) error {
	return nil
}

func (fp *testMysqlWriter) WriteResultSetRow(mrs *MysqlResultSet, cnt uint64) error {
	return nil
}

func (fp *testMysqlWriter) ResetStatistics() {}
func (fp *testMysqlWriter) Reset(_ *Session) {}

func (fp *testMysqlWriter) CalculateOutTrafficBytes(reset bool) (int64, int64) { return 0, 0 }

func (fp *testMysqlWriter) IsEstablished() bool {
	return true
}

func (fp *testMysqlWriter) SetEstablished() {}

func (fp *testMysqlWriter) ConnectionID() uint32 {
	return fakeConnectionID
}

func (fp *testMysqlWriter) Peer() string {
	return "0.0.0.0:0"
}

func (fp *testMysqlWriter) GetDatabaseName() string {
	return fp.database
}

func (fp *testMysqlWriter) SetDatabaseName(s string) {
	fp.database = s
}

func (fp *testMysqlWriter) GetUserName() string {
	return fp.username
}

func (fp *testMysqlWriter) SetUserName(s string) {
	fp.username = s
}

func (fp *testMysqlWriter) Close() {}

func (fp *testMysqlWriter) Disconnect() error {
	return nil
}

func (fp *testMysqlWriter) WriteLocalInfileRequest(filename string) error {
	return nil
}

func (fp *testMysqlWriter) Flush() error {
	return nil
}

func (fp *testMysqlWriter) MakeColumnDefData(ctx context.Context, columns []*planPb.ColDef, directIntegerLengths ...uint32) ([][]byte, error) {
	if fp.makeColumnDefDataFunc != nil {
		return fp.makeColumnDefDataFunc(ctx, columns)
	}
	return nil, nil
}

func newMrsForDate() *MysqlResultSet {
	mrs := &MysqlResultSet{}

	col1 := &MysqlColumn{}
	col1.SetName("a")
	col1.SetColumnType(defines.MYSQL_TYPE_DATE)

	mrs.AddColumn(col1)

	dt, _ := types.ParseDateCast("2024-12-18")
	rows := [][]any{
		{dt},
	}

	for _, row := range rows {
		mrs.AddRow(row)
	}

	return mrs
}

func Test_appendResultSetDate(t *testing.T) {
	ctx := context.TODO()
	convey.Convey("append result set date", t, func() {
		sv, err := getSystemVariables("test/system_vars_config.toml")
		if err != nil {
			t.Error(err)
		}
		pu := config.NewParameterUnit(sv, nil, nil, nil)
		pu.SV.SkipCheckUser = true
		pu.SV.KillRountinesInterval = 0
		setSessionAlloc("", NewLeakCheckAllocator())
		setPu("", pu)
		ioses, err := NewIOSession(&testConn{}, pu, "")
		convey.ShouldBeNil(err)
		proto := NewMysqlClientProtocol("", 0, ioses, 1024, sv)

		ses := NewSession(ctx, "", proto, nil)
		proto.ses = ses

		err = proto.appendResultSetTextRow(newMrsForDate(), 0)
		convey.So(err, convey.ShouldBeNil)
	})
}

func newMrsForBinary() *MysqlResultSet {
	mrs := &MysqlResultSet{}

	col1 := &MysqlColumn{}
	col1.SetName("a")
	col1.SetColumnType(defines.MYSQL_TYPE_VARCHAR)

	col2 := &MysqlColumn{}
	col2.SetName("b")
	col2.SetColumnType(defines.MYSQL_TYPE_STRING)

	col3 := &MysqlColumn{}
	col3.SetName("c")
	col3.SetColumnType(defines.MYSQL_TYPE_JSON)

	mrs.AddColumn(col1)
	mrs.AddColumn(col2)
	mrs.AddColumn(col3)

	c3, _ := bytejson.CreateByteJSON("c1")

	rows := [][]any{
		{"a1", []byte("b1"), c3},
	}

	for _, row := range rows {
		mrs.AddRow(row)
	}

	return mrs
}

func newMrsForBinary2() *MysqlResultSet {
	mrs := &MysqlResultSet{}

	col3 := &MysqlColumn{}
	col3.SetName("c")
	col3.SetColumnType(defines.MYSQL_TYPE_JSON)

	mrs.AddColumn(col3)

	c3, _ := bytejson.CreateByteJSON("c1")

	rows := [][]any{
		{c3},
	}

	for _, row := range rows {
		mrs.AddRow(row)
	}

	return mrs
}

func Test_appendResultSet(t *testing.T) {
	ctx := context.TODO()
	convey.Convey("append result set binary row", t, func() {
		sv, err := getSystemVariables("test/system_vars_config.toml")
		if err != nil {
			t.Error(err)
		}
		pu := config.NewParameterUnit(sv, nil, nil, nil)
		pu.SV.SkipCheckUser = true
		pu.SV.KillRountinesInterval = 0
		setSessionAlloc("", NewLeakCheckAllocator())
		setPu("", pu)
		ioses, err := NewIOSession(&testConn{}, pu, "")
		convey.ShouldBeNil(err)
		proto := NewMysqlClientProtocol("", 0, ioses, 1024, sv)

		ses := NewSession(ctx, "", proto, nil)
		proto.ses = ses

		err = proto.appendResultSetBinaryRow(newMrsForBinary(), 0)
		convey.So(err, convey.ShouldBeNil)
	})

	convey.Convey("append result set text row", t, func() {
		sv, err := getSystemVariables("test/system_vars_config.toml")
		if err != nil {
			t.Error(err)
		}
		pu := config.NewParameterUnit(sv, nil, nil, nil)
		pu.SV.SkipCheckUser = true
		pu.SV.KillRountinesInterval = 0
		setSessionAlloc("", NewLeakCheckAllocator())
		setPu("", pu)
		ioses, err := NewIOSession(&testConn{}, pu, "")
		convey.ShouldBeNil(err)
		proto := NewMysqlClientProtocol("", 0, ioses, 1024, sv)

		ses := NewSession(ctx, "", proto, nil)
		proto.ses = ses

		err = proto.appendResultSetTextRow(newMrsForBinary(), 0)
		convey.So(err, convey.ShouldBeNil)
	})
}

func Test_appendResultSetBinaryRow_error(t *testing.T) {
	ctx := context.TODO()
	convey.Convey("append result set binary row", t, func() {
		sv, err := getSystemVariables("test/system_vars_config.toml")
		if err != nil {
			t.Error(err)
		}
		pu := config.NewParameterUnit(sv, nil, nil, nil)
		pu.SV.SkipCheckUser = true
		pu.SV.KillRountinesInterval = 0
		setSessionAlloc("", NewLeakCheckAllocator())
		setPu("", pu)
		ioses, err := NewIOSession(&testConn{}, pu, "")
		convey.ShouldBeNil(err)
		proto := NewMysqlClientProtocol("", 0, ioses, 1024, sv)

		ses := NewSession(ctx, "", proto, nil)
		proto.ses = ses

		mrs := newMrsForBinary()

		testFun := func(col int) {
			switch col {
			case 0:
				stub1 := gostub.Stub(&AppendCountOfBytesLenEnc, func(mp *MysqlProtocolImpl, value []byte) error {
					return moerr.NewInternalError(ctx, "AppendCountOfBytesLenEnc return error")
				})
				defer stub1.Reset()
			case 1, 2:
				stub1 := gostub.Stub(&AppendStringLenEnc, func(mp *MysqlProtocolImpl, value string) error {
					return moerr.NewInternalError(ctx, "AppendStringLenEnc return error")
				})
				defer stub1.Reset()
			default:
				panic("usp")
			}

			err = proto.appendResultSetBinaryRow(mrs, 0)
			convey.So(err, convey.ShouldNotBeNil)
		}
		for i := 0; i < int(mrs.GetColumnCount()); i++ {
			testFun(i)
		}

		mrs2 := newMrsForBinary2()
		testFun2 := func(col int) {
			switch col {
			case 0:
				stub1 := gostub.Stub(&AppendStringLenEnc, func(mp *MysqlProtocolImpl, value string) error {
					return moerr.NewInternalError(ctx, "AppendStringLenEnc return error")
				})
				defer stub1.Reset()
			default:
				panic("usp")
			}

			err = proto.appendResultSetBinaryRow(mrs2, 0)
			convey.So(err, convey.ShouldNotBeNil)
		}
		for i := 0; i < int(mrs2.GetColumnCount()); i++ {
			testFun2(i)
		}
	})
	convey.Convey("append result set binary row", t, func() {
		sv, err := getSystemVariables("test/system_vars_config.toml")
		if err != nil {
			t.Error(err)
		}
		pu := config.NewParameterUnit(sv, nil, nil, nil)
		pu.SV.SkipCheckUser = true
		pu.SV.KillRountinesInterval = 0
		setSessionAlloc("", NewLeakCheckAllocator())
		setPu("", pu)
		ioses, err := NewIOSession(&testConn{}, pu, "")
		convey.ShouldBeNil(err)
		proto := NewMysqlClientProtocol("", 0, ioses, 1024, sv)

		ses := NewSession(ctx, "", proto, nil)
		proto.ses = ses

		mrs := newMrsForBinary()

		testFun := func(col int) {
			switch col {
			case 0:
				stub1 := gostub.Stub(&AppendCountOfBytesLenEnc, func(mp *MysqlProtocolImpl, value []byte) error {
					return moerr.NewInternalError(ctx, "AppendCountOfBytesLenEnc return error")
				})
				defer stub1.Reset()
			case 1, 2:
				stub1 := gostub.Stub(&AppendStringLenEnc, func(mp *MysqlProtocolImpl, value string) error {
					return moerr.NewInternalError(ctx, "AppendStringLenEnc return error")
				})
				defer stub1.Reset()
			default:
				panic("usp")
			}

			err = proto.appendResultSetTextRow(mrs, 0)
			convey.So(err, convey.ShouldNotBeNil)
		}
		for i := 0; i < int(mrs.GetColumnCount()); i++ {
			testFun(i)
		}

		mrs2 := newMrsForBinary2()
		testFun2 := func(col int) {
			switch col {
			case 0:
				stub1 := gostub.Stub(&AppendStringLenEnc, func(mp *MysqlProtocolImpl, value string) error {
					return moerr.NewInternalError(ctx, "AppendStringLenEnc return error")
				})
				defer stub1.Reset()
			default:
				panic("usp")
			}

			err = proto.appendResultSetTextRow(mrs2, 0)
			convey.So(err, convey.ShouldNotBeNil)
		}
		for i := 0; i < int(mrs2.GetColumnCount()); i++ {
			testFun2(i)
		}
	})
}

type kase struct {
	sql string
	mrs *MysqlResultSet
	bat *batch.Batch
}

func makeKases(t *testing.T) []kase {
	t.Helper()
	kases1 := []kase{
		{
			sql: "select bool",
			mrs: makeMysqlBoolResultSet(),
		},
		{
			sql: "select bit",
			mrs: makeMysqlBitResultSet(),
		},
		{
			sql: "select rowid",
			mrs: makeMysqlRowIdResultSet(),
		},
		{
			sql: "select json",
			mrs: makeMysqlJsonResultSet(),
		},
		{
			sql: "select decimal",
			mrs: makeMysqlDecimalResultSet(),
		},
		{
			sql: "select uuid",
			mrs: makeMysqlUUIDResultSet(),
		},
		{
			sql: "select tiny",
			mrs: makeMysqlTinyIntResultSet(false),
		},
		{
			sql: "select tinyu",
			mrs: makeMysqlTinyIntResultSet(true),
		},
		{
			sql: "select short",
			mrs: makeMysqlShortResultSet(false),
		},
		{
			sql: "select shortu",
			mrs: makeMysqlShortResultSet(true),
		},
		{
			sql: "select long",
			mrs: makeMysqlLongResultSet(false),
		},
		{
			sql: "select longu",
			mrs: makeMysqlLongResultSet(true),
		},
		{
			sql: "select longlong",
			mrs: makeMysqlLongLongResultSet(false),
		},
		{
			sql: "select longlongu",
			mrs: makeMysqlLongLongResultSet(true),
		},
		{
			sql: "select int24",
			mrs: makeMysqlInt24ResultSet(false),
		},
		{
			sql: "select int24u",
			mrs: makeMysqlInt24ResultSet(true),
		},

		{
			sql: "select varchar",
			mrs: makeMysqlVarcharResultSet(),
		},
		{
			sql: "select varstring",
			mrs: makeMysqlVarStringResultSet(),
		},
		{
			sql: "select string",
			mrs: makeMysqlStringResultSet(),
		},
		{
			sql: "select date",
			mrs: makeMysqlDateResultSet(),
		},
		{
			sql: "select time",
			mrs: makeMysqlTimeResultSet(),
		},
		{
			sql: "select time2",
			mrs: makeMysqlTimeResultSet2(),
		},
		{
			sql: "select datetime",
			mrs: makeMysqlDatetimeResultSet2(),
		},
		{
			sql: "select datetime",
			mrs: makeMysqlDatetimeResultSet3(),
		},
		{
			sql: "select timestamp",
			mrs: makeMysqlTimestampResultSet(),
		},
		{
			sql: "select 16mbrow",
			mrs: make16MBRowResultSet(),
		},
	}
	kases2 := []kase{
		{
			sql: "select year",
			mrs: makeMysqlYearResultSet(false),
		},
		{
			sql: "select yearu",
			mrs: makeMysqlYearResultSet(true),
		},
		{
			sql: "select float",
			mrs: makeMysqlFloatResultSet(),
		},
		{
			sql: "select double",
			mrs: makeMysqlDoubleResultSet(),
		},
		{
			sql: "select 9columns",
			mrs: make9ColumnsResultSet(),
		},
		{
			sql: "select 16mb",
			mrs: makeMoreThan16MBResultSet(),
		},
	}

	kases := make([]kase, 0, len(kases1)+len(kases2))
	kases = append(kases, kases1...)
	kases = append(kases, kases2...)
	mp := mpool.MustNewZero()
	t.Cleanup(func() {
		defer mpool.DeleteMPool(mp)
		require.Zero(t, mp.CurrNB())
	})
	for i := 0; i < len(kases); i++ {
		mrs := kases[i].mrs
		bat := batch.NewWithSize(int(mrs.GetColumnCount()))
		t.Cleanup(func() { bat.Clean(mp) })
		for colIdx := uint64(0); colIdx < mrs.GetColumnCount(); colIdx++ {
			col, err := mrs.GetColumn(context.TODO(), colIdx)
			convey.So(err, convey.ShouldBeNil)
			switch col.ColumnType() {
			case defines.MYSQL_TYPE_BOOL:
				vecData := make([]bool, 0)
				for i := 0; i < len(mrs.Data); i++ {
					vecData = append(vecData, mrs.Data[i][colIdx].(bool))
				}
				bat.Vecs[colIdx] = testutil.NewBoolVector(len(mrs.Data), types.T_bool.ToType(), mp, false, nil, vecData)
			case defines.MYSQL_TYPE_BIT:
				vecData := make([]uint64, 0)
				for i := 0; i < len(mrs.Data); i++ {
					vecData = append(vecData, mrs.Data[i][colIdx].(uint64))
				}
				bat.Vecs[colIdx] = testutil.NewUInt64Vector(len(mrs.Data), types.T_bit.ToType(), mp, false, nil, vecData)
			case defines.MYSQL_TYPE_TINY:
				switch mrs.Data[0][colIdx].(type) {
				case int8:
					vecData := make([]int8, 0)
					for i := 0; i < len(mrs.Data); i++ {
						vecData = append(vecData, mrs.Data[i][colIdx].(int8))
					}
					bat.Vecs[colIdx] = testutil.NewInt8Vector(len(mrs.Data), types.T_int8.ToType(), mp, false, nil, vecData)
				case uint8:
					vecData := make([]uint8, 0)
					for i := 0; i < len(mrs.Data); i++ {
						vecData = append(vecData, mrs.Data[i][colIdx].(uint8))
					}
					bat.Vecs[colIdx] = testutil.NewUInt8Vector(len(mrs.Data), types.T_uint8.ToType(), mp, false, nil, vecData)
				}
			case defines.MYSQL_TYPE_SHORT, defines.MYSQL_TYPE_YEAR:
				switch mrs.Data[0][colIdx].(type) {
				case int16:
					vecData := make([]int16, 0)
					for i := 0; i < len(mrs.Data); i++ {
						vecData = append(vecData, mrs.Data[i][colIdx].(int16))
					}
					bat.Vecs[colIdx] = testutil.NewInt16Vector(len(mrs.Data), types.T_int16.ToType(), mp, false, nil, vecData)
				case uint16:
					vecData := make([]uint16, 0)
					for i := 0; i < len(mrs.Data); i++ {
						vecData = append(vecData, mrs.Data[i][colIdx].(uint16))
					}
					bat.Vecs[colIdx] = testutil.NewUInt16Vector(len(mrs.Data), types.T_uint16.ToType(), mp, false, nil, vecData)
				}
			case defines.MYSQL_TYPE_LONG, defines.MYSQL_TYPE_INT24:
				switch mrs.Data[0][colIdx].(type) {
				case int32:
					vecData := make([]int32, 0)

					for i := 0; i < len(mrs.Data); i++ {
						vecData = append(vecData, mrs.Data[i][colIdx].(int32))
					}
					bat.Vecs[colIdx] = testutil.NewInt32Vector(len(mrs.Data), types.T_int32.ToType(), mp, false, nil, vecData)
				case uint32:
					vecData := make([]uint32, 0)
					for i := 0; i < len(mrs.Data); i++ {
						vecData = append(vecData, mrs.Data[i][colIdx].(uint32))
					}
					bat.Vecs[colIdx] = testutil.NewUInt32Vector(len(mrs.Data), types.T_uint32.ToType(), mp, false, nil, vecData)
				}

			case defines.MYSQL_TYPE_LONGLONG:
				switch mrs.Data[0][colIdx].(type) {
				case int64:
					vecData := make([]int64, 0)
					for i := 0; i < len(mrs.Data); i++ {
						vecData = append(vecData, mrs.Data[i][colIdx].(int64))
					}
					bat.Vecs[colIdx] = testutil.NewInt64Vector(len(mrs.Data), types.T_int64.ToType(), mp, false, nil, vecData)
				case uint64:
					vecData := make([]uint64, 0)
					for i := 0; i < len(mrs.Data); i++ {
						vecData = append(vecData, mrs.Data[i][colIdx].(uint64))
					}
					bat.Vecs[colIdx] = testutil.NewUInt64Vector(len(mrs.Data), types.T_uint64.ToType(), mp, false, nil, vecData)
				}
			case defines.MYSQL_TYPE_VARCHAR:
				switch mrs.Data[0][colIdx].(type) {
				case []uint8:
					vecData := make([]string, 0)
					for i := 0; i < len(mrs.Data); i++ {
						vecData = append(vecData, string(mrs.Data[i][colIdx].([]uint8)))
					}
					bat.Vecs[colIdx] = testutil.NewStringVector(len(mrs.Data), types.T_binary.ToType(), mp, false, nil, vecData)
				case types.Rowid:
					vecData := make([]string, 0)
					for i := 0; i < len(mrs.Data); i++ {
						vecData = append(vecData, string(mrs.Data[i][colIdx].(types.Rowid).String()))
					}
					bat.Vecs[colIdx] = testutil.NewStringVector(len(mrs.Data), types.T_Rowid.ToType(), mp, false, nil, vecData)
				}
			case defines.MYSQL_TYPE_VAR_STRING:
				switch mrs.Data[0][colIdx].(type) {
				case []uint8:
					vecData := make([]string, 0)
					for i := 0; i < len(mrs.Data); i++ {
						vecData = append(vecData, string(mrs.Data[i][colIdx].([]uint8)))
					}
					bat.Vecs[colIdx] = testutil.NewStringVector(len(mrs.Data), types.T_varchar.ToType(), mp, false, nil, vecData)
				case types.Datetime:
					vecData := make([]string, 0)
					for i := 0; i < len(mrs.Data); i++ {
						vecData = append(vecData, mrs.Data[i][colIdx].(types.Datetime).String())
					}
					bat.Vecs[colIdx] = testutil.NewDatetimeVector(len(mrs.Data), types.T_datetime.ToType(), mp, false, nil, vecData)
				}
			case defines.MYSQL_TYPE_STRING:
				vecData := make([]string, 0)
				for i := 0; i < len(mrs.Data); i++ {
					vecData = append(vecData, string(mrs.Data[i][colIdx].([]uint8)))
				}
				bat.Vecs[colIdx] = testutil.NewStringVector(len(mrs.Data), types.T_char.ToType(), mp, false, nil, vecData)
			case defines.MYSQL_TYPE_GEOMETRY:
				vec := vector.NewVec(types.T_geometry.ToType(), mp)
				vecData := make([][]byte, 0, len(mrs.Data))
				for i := 0; i < len(mrs.Data); i++ {
					vecData = append(vecData, mrs.Data[i][colIdx].([]byte))
				}
				if err := vector.AppendBytesList(vec, vecData, nil, mp); err != nil {
					panic(err)
				}
				bat.Vecs[colIdx] = vec
			case defines.MYSQL_TYPE_DATE:
				vecData := make([]string, 0)
				for i := 0; i < len(mrs.Data); i++ {
					vecData = append(vecData, mrs.Data[i][colIdx].(types.Date).String())
				}
				bat.Vecs[colIdx] = testutil.NewDateVector(len(mrs.Data), types.T_date.ToType(), mp, false, nil, vecData)
			case defines.MYSQL_TYPE_TIME:
				scale := col.Length()
				vecData := make([]string, 0)
				for i := 0; i < len(mrs.Data); i++ {
					vecData = append(vecData, mrs.Data[i][colIdx].(types.Time).String2(int32(scale)))
				}
				typ := types.T_time.ToType()
				typ.Scale = int32(scale)
				bat.Vecs[colIdx] = testutil.NewTimeVector(len(mrs.Data), typ, mp, false, nil, vecData)

			case defines.MYSQL_TYPE_DATETIME:
				scale := col.Length()
				vecData := make([]string, 0)
				for i := 0; i < len(mrs.Data); i++ {
					vecData = append(vecData, mrs.Data[i][colIdx].(types.Datetime).String2(int32(scale)))
				}
				typ := types.T_datetime.ToType()
				typ.Scale = int32(scale)
				bat.Vecs[colIdx] = testutil.NewDatetimeVector(len(mrs.Data), typ, mp, false, nil, vecData)
			case defines.MYSQL_TYPE_FLOAT:
				vecData := make([]float32, 0)
				for i := 0; i < len(mrs.Data); i++ {
					vecData = append(vecData, mrs.Data[i][colIdx].(float32))
				}
				bat.Vecs[colIdx] = testutil.NewFloat32Vector(len(mrs.Data), types.T_float32.ToType(), mp, false, nil, vecData)

			case defines.MYSQL_TYPE_DOUBLE:
				vecData := make([]float64, 0)
				for i := 0; i < len(mrs.Data); i++ {
					vecData = append(vecData, mrs.Data[i][colIdx].(float64))
				}
				bat.Vecs[colIdx] = testutil.NewFloat64Vector(len(mrs.Data), types.T_float64.ToType(), mp, false, nil, vecData)

			case defines.MYSQL_TYPE_JSON:
				bat.Vecs[colIdx] = testutil.NewJsonVector(len(mrs.Data), types.T_json.ToType(), mp, true, nil, nil)
			case defines.MYSQL_TYPE_DECIMAL:
				vecData := make([]types.Decimal64, 0)
				for i := 0; i < len(mrs.Data); i++ {
					vecData = append(vecData, mrs.Data[i][colIdx].(types.Decimal64))
				}
				bat.Vecs[colIdx] = testutil.NewDecimal64Vector(len(mrs.Data), types.T_decimal64.ToType(), mp, false, nil, vecData)
			case defines.MYSQL_TYPE_UUID:
				vecData := make([]types.Uuid, 0)
				for i := 0; i < len(mrs.Data); i++ {
					vecData = append(vecData, mrs.Data[i][colIdx].(types.Uuid))
				}
				bat.Vecs[colIdx] = testutil.NewUUIDVector(len(mrs.Data), types.T_uuid.ToType(), mp, false, nil, vecData)
			case defines.MYSQL_TYPE_TIMESTAMP:
				vecData := make([]string, 0)
				for i := 0; i < len(mrs.Data); i++ {
					vecData = append(vecData, mrs.Data[i][colIdx].(types.Timestamp).String2(time.UTC, 6))
				}
				bat.Vecs[colIdx] = testutil.NewTimestampVector(len(mrs.Data), types.T_timestamp.ToType(), mp, false, nil, vecData)

			default:
				panic(fmt.Sprintf("usp %v", col.ColumnType()))
			}
		}
		kases[i].bat = bat
	}
	return kases
}

func Test_appendResultSet2(t *testing.T) {
	ctx := context.TODO()
	convey.Convey("append result set", t, func() {
		sv, err := getSystemVariables("test/system_vars_config.toml")
		if err != nil {
			t.Error(err)
		}
		pu := config.NewParameterUnit(sv, nil, nil, nil)
		pu.SV.SkipCheckUser = true
		pu.SV.KillRountinesInterval = 0
		setSessionAlloc("", NewLeakCheckAllocator())
		setPu("", pu)
		ioses, err := NewIOSession(&testConn{}, pu, "")
		require.NoError(t, err)
		proto := NewMysqlClientProtocol("", 0, ioses, 1024, sv)

		ses := NewSession(ctx, "", proto, nil)
		proto.ses = ses
		defer func() {
			ses.Close()
			proto.Close()
			require.NoError(t, ioses.Close())
		}()

		kases := makeKases(t)
		for _, kse := range kases {
			mrs := kse.mrs
			bat := kse.bat

			fun := func() {
				colSlices := &ColumnSlices{
					ctx:             context.TODO(),
					colIdx2SliceIdx: make([]int, len(bat.Vecs)),
					dataSet:         bat,
				}
				defer colSlices.Close()
				err = convertBatchToSlices(context.TODO(), ses, bat, colSlices)
				convey.So(err, convey.ShouldBeNil)

				err = proto.appendResultSetBinaryRow2(mrs, colSlices, 0)
				convey.So(err, convey.ShouldBeNil)
			}
			fun()
		}
	})
}

func Test_appendResultSet3(t *testing.T) {
	ctx := context.TODO()
	convey.Convey("append result set", t, func() {
		sv, err := getSystemVariables("test/system_vars_config.toml")
		if err != nil {
			t.Error(err)
		}
		pu := config.NewParameterUnit(sv, nil, nil, nil)
		pu.SV.SkipCheckUser = true
		pu.SV.KillRountinesInterval = 0
		setSessionAlloc("", NewLeakCheckAllocator())
		setPu("", pu)
		ioses, err := NewIOSession(&testConn{}, pu, "")
		require.NoError(t, err)
		proto := NewMysqlClientProtocol("", 0, ioses, 1024, sv)

		ses := NewSession(ctx, "", proto, nil)
		proto.ses = ses
		defer func() {
			ses.Close()
			proto.Close()
			require.NoError(t, ioses.Close())
		}()

		kases := makeKases(t)
		for _, kse := range kases {
			mrs := kse.mrs
			bat := kse.bat

			fun := func() {
				colSlices := &ColumnSlices{
					ctx:             context.TODO(),
					colIdx2SliceIdx: make([]int, len(bat.Vecs)),
					dataSet:         bat,
				}
				defer colSlices.Close()
				err = convertBatchToSlices(context.TODO(), ses, bat, colSlices)
				convey.So(err, convey.ShouldBeNil)

				err = proto.appendResultSetTextRow2(mrs, colSlices, 0)
				convey.So(err, convey.ShouldBeNil)
			}
			fun()
		}
	})
}

func Test_appendResultSet4(t *testing.T) {
	ctx := context.TODO()
	convey.Convey("append result set", t, func() {
		sv, err := getSystemVariables("test/system_vars_config.toml")
		if err != nil {
			t.Error(err)
		}
		pu := config.NewParameterUnit(sv, nil, nil, nil)
		pu.SV.SkipCheckUser = true
		pu.SV.KillRountinesInterval = 0
		setSessionAlloc("", NewLeakCheckAllocator())
		setPu("", pu)
		ioses, err := NewIOSession(&testConn{}, pu, "")
		require.NoError(t, err)
		proto := NewMysqlClientProtocol("", 0, ioses, 1024, sv)

		ses := NewSession(ctx, "", proto, nil)
		proto.ses = ses
		defer func() {
			ses.Close()
			proto.Close()
			require.NoError(t, ioses.Close())
		}()

		kases := makeKases(t)
		for _, kse := range kases {
			mrs := kse.mrs
			bat := kse.bat

			if mrs.GetColumnCount() > 1 {
				continue
			}

			fun := func() {
				colSlices := &ColumnSlices{
					ctx:             context.TODO(),
					colIdx2SliceIdx: make([]int, len(bat.Vecs)),
					dataSet:         bat,
				}
				defer colSlices.Close()
				err = convertBatchToSlices(context.TODO(), ses, bat, colSlices)
				convey.So(err, convey.ShouldBeNil)

				col, _ := mrs.GetColumn(context.TODO(), 0)

				switch col.ColumnType() {
				case defines.MYSQL_TYPE_BOOL:
					bhStub := gostub.Stub(&GetBool, func(slices *ColumnSlices, rowIdx uint64, colIdx uint64) (bool, error) {
						return false, moerr.NewInternalError(context.TODO(), "invalid bool slice")
					})
					defer bhStub.Reset()
				case defines.MYSQL_TYPE_BIT:
					bhStub := gostub.Stub(&GetUint64, func(slices *ColumnSlices, rowIdx uint64, colIdx uint64) (uint64, error) {
						return 0, moerr.NewInternalError(context.TODO(), "invalid uint64 slice")
					})
					defer bhStub.Reset()
				case defines.MYSQL_TYPE_VARCHAR,
					defines.MYSQL_TYPE_JSON:
					bhStub := gostub.Stub(&GetBytesBased, func(slices *ColumnSlices, rowIdx uint64, colIdx uint64) ([]byte, error) {
						return nil, moerr.NewInternalError(context.TODO(), "invalid []byte slice")
					})
					defer bhStub.Reset()
					bhStub2 := gostub.Stub(&GetStringBased, func(slices *ColumnSlices, rowIdx uint64, colIdx uint64) (string, error) {
						return "", moerr.NewInternalError(context.TODO(), "invalid []byte slice")
					})
					defer bhStub2.Reset()
				case defines.MYSQL_TYPE_DECIMAL:
					bhStub := gostub.Stub(&AppendDecimal, func(dst []byte, slices *ColumnSlices, rowIdx uint64, colIdx uint64) ([]byte, error) {
						return dst, moerr.NewInternalError(context.TODO(), "invalid decimal slice")
					})
					defer bhStub.Reset()
				case defines.MYSQL_TYPE_UUID:
					bhStub := gostub.Stub(&GetUUID, func(slices *ColumnSlices, rowIdx uint64, colIdx uint64) (string, error) {
						return "", moerr.NewInternalError(context.TODO(), "invalid uuid slice")
					})
					defer bhStub.Reset()
				case defines.MYSQL_TYPE_TINY,
					defines.MYSQL_TYPE_SHORT,
					defines.MYSQL_TYPE_INT24,
					defines.MYSQL_TYPE_LONG,
					defines.MYSQL_TYPE_YEAR,
					defines.MYSQL_TYPE_LONGLONG:
					bhStub := gostub.Stub(&GetInt64, func(slices *ColumnSlices, rowIdx uint64, colIdx uint64) (int64, error) {
						return 0, moerr.NewInternalError(context.TODO(), "invalid int64 slice")
					})
					defer bhStub.Reset()
					bhStub2 := gostub.Stub(&GetUint64, func(slices *ColumnSlices, rowIdx uint64, colIdx uint64) (uint64, error) {
						return 0, moerr.NewInternalError(context.TODO(), "invalid uint64 slice")
					})
					defer bhStub2.Reset()
				case defines.MYSQL_TYPE_VAR_STRING:
					bhStub := gostub.Stub(&GetBytesBased, func(slices *ColumnSlices, rowIdx uint64, colIdx uint64) ([]byte, error) {
						return nil, moerr.NewInternalError(context.TODO(), "invalid []byte slice")
					})
					defer bhStub.Reset()
					bhStub2 := gostub.Stub(&GetDatetime, func(slices *ColumnSlices, rowIdx uint64, colIdx uint64) (string, error) {
						return "", moerr.NewInternalError(context.TODO(), "invalid string slice")
					})
					defer bhStub2.Reset()
				case defines.MYSQL_TYPE_STRING, defines.MYSQL_TYPE_BLOB, defines.MYSQL_TYPE_TEXT, defines.MYSQL_TYPE_GEOMETRY:
					bhStub := gostub.Stub(&GetBytesBased, func(slices *ColumnSlices, rowIdx uint64, colIdx uint64) ([]byte, error) {
						return nil, moerr.NewInternalError(context.TODO(), "invalid []byte slice")
					})
					defer bhStub.Reset()
				case defines.MYSQL_TYPE_DATE:
					bhStub := gostub.Stub(&GetDate, func(slices *ColumnSlices, rowIdx uint64, colIdx uint64) (types.Date, error) {
						return types.Date(0), moerr.NewInternalError(context.TODO(), "invalid date slice")
					})
					defer bhStub.Reset()
				case defines.MYSQL_TYPE_TIME:
					bhStub2 := gostub.Stub(&GetTime, func(slices *ColumnSlices, rowIdx uint64, colIdx uint64) (string, error) {
						return "", moerr.NewInternalError(context.TODO(), "invalid string slice")
					})
					defer bhStub2.Reset()
				case defines.MYSQL_TYPE_DATETIME:
					bhStub2 := gostub.Stub(&GetDatetime, func(slices *ColumnSlices, rowIdx uint64, colIdx uint64) (string, error) {
						return "", moerr.NewInternalError(context.TODO(), "invalid string slice")
					})
					defer bhStub2.Reset()

				case defines.MYSQL_TYPE_TIMESTAMP:
					bhStub2 := gostub.Stub(&GetTimestamp, func(slices *ColumnSlices, rowIdx uint64, colIdx uint64, timeZone *time.Location) (string, error) {
						return "", moerr.NewInternalError(context.TODO(), "invalid string slice")
					})
					defer bhStub2.Reset()
					bhStub3 := gostub.Stub(&GetDatetime, func(slices *ColumnSlices, rowIdx uint64, colIdx uint64) (string, error) {
						return "", moerr.NewInternalError(context.TODO(), "invalid string slice")
					})
					defer bhStub3.Reset()
				case defines.MYSQL_TYPE_FLOAT:
					bhStub := gostub.Stub(&GetFloat32, func(slices *ColumnSlices, rowIdx uint64, colIdx uint64) (float32, error) {
						return 0, moerr.NewInternalError(context.TODO(), "invalid float32 slice")
					})
					defer bhStub.Reset()
				case defines.MYSQL_TYPE_DOUBLE:
					bhStub := gostub.Stub(&GetFloat64, func(slices *ColumnSlices, rowIdx uint64, colIdx uint64) (float64, error) {
						return 0, moerr.NewInternalError(context.TODO(), "invalid float64 slice")
					})
					defer bhStub.Reset()
				default:
					panic(fmt.Sprintf("usp %v %v", col.Name(), col.ColumnType()))
				}

				err = proto.appendResultSetTextRow2(mrs, colSlices, 0)
				convey.So(err, convey.ShouldNotBeNil)
			}
			fun()
		}
	})
}

func Test_appendResultSetUUIDVarString(t *testing.T) {
	ctx := context.TODO()
	convey.Convey("append result set uuid as var string", t, func() {
		sv, err := getSystemVariables("test/system_vars_config.toml")
		if err != nil {
			t.Error(err)
		}
		pu := config.NewParameterUnit(sv, nil, nil, nil)
		pu.SV.SkipCheckUser = true
		pu.SV.KillRountinesInterval = 0
		setSessionAlloc("", NewLeakCheckAllocator())
		setPu("", pu)
		ioses, err := NewIOSession(&testConn{}, pu, "")
		convey.ShouldBeNil(err)
		proto := NewMysqlClientProtocol("", 0, ioses, 1024, sv)

		ses := NewSession(ctx, "", proto, nil)
		proto.ses = ses

		mrs := &MysqlResultSet{}
		mysqlCol := new(MysqlColumn)
		mysqlCol.SetName("uuid_col")
		mysqlCol.SetColumnType(defines.MYSQL_TYPE_VAR_STRING)
		mysqlCol.SetCharset(uint16(Utf8mb4CollationID))
		mrs.AddColumn(mysqlCol)

		mp := mpool.MustNewZero()
		bat := batch.NewWithSize(1)
		u := types.Uuid{}
		for i := 0; i < len(u); i++ {
			u[i] = byte(i + 1)
		}
		bat.Vecs[0] = testutil.NewUUIDVector(1, types.T_uuid.ToType(), mp, false, nil, []types.Uuid{u})
		bat.SetRowCount(1)

		colSlices := &ColumnSlices{
			ctx:             context.TODO(),
			colIdx2SliceIdx: make([]int, len(bat.Vecs)),
			dataSet:         bat,
		}
		defer colSlices.Close()

		err = convertBatchToSlices(context.TODO(), ses, bat, colSlices)
		convey.So(err, convey.ShouldBeNil)

		err = proto.appendResultSetBinaryRow2(mrs, colSlices, 0)
		convey.So(err, convey.ShouldBeNil)

		err = proto.appendResultSetTextRow2(mrs, colSlices, 0)
		convey.So(err, convey.ShouldBeNil)
	})
}

func Test_appendResultSet5(t *testing.T) {
	ctx := context.TODO()
	convey.Convey("append result set", t, func() {
		sv, err := getSystemVariables("test/system_vars_config.toml")
		if err != nil {
			t.Error(err)
		}
		pu := config.NewParameterUnit(sv, nil, nil, nil)
		pu.SV.SkipCheckUser = true
		pu.SV.KillRountinesInterval = 0
		setSessionAlloc("", NewLeakCheckAllocator())
		setPu("", pu)
		ioses, err := NewIOSession(&testConn{}, pu, "")
		require.NoError(t, err)
		proto := NewMysqlClientProtocol("", 0, ioses, 1024, sv)

		ses := NewSession(ctx, "", proto, nil)
		proto.ses = ses
		defer func() {
			ses.Close()
			proto.Close()
			require.NoError(t, ioses.Close())
		}()

		kases := makeKases(t)
		for _, kse := range kases {
			mrs := kse.mrs
			bat := kse.bat

			if mrs.GetColumnCount() > 1 {
				continue
			}

			fun := func() {
				colSlices := &ColumnSlices{
					ctx:             context.TODO(),
					colIdx2SliceIdx: make([]int, len(bat.Vecs)),
					dataSet:         bat,
				}
				defer colSlices.Close()
				err = convertBatchToSlices(context.TODO(), ses, bat, colSlices)
				convey.So(err, convey.ShouldBeNil)

				col, _ := mrs.GetColumn(context.TODO(), 0)

				switch col.ColumnType() {
				case defines.MYSQL_TYPE_BOOL:
					bhStub := gostub.Stub(&GetBool, func(slices *ColumnSlices, rowIdx uint64, colIdx uint64) (bool, error) {
						return false, moerr.NewInternalError(context.TODO(), "invalid bool slice")
					})
					defer bhStub.Reset()
				case defines.MYSQL_TYPE_BIT:
					bhStub := gostub.Stub(&GetUint64, func(slices *ColumnSlices, rowIdx uint64, colIdx uint64) (uint64, error) {
						return 0, moerr.NewInternalError(context.TODO(), "invalid uint64 slice")
					})
					defer bhStub.Reset()
				case defines.MYSQL_TYPE_VARCHAR,
					defines.MYSQL_TYPE_JSON:
					bhStub := gostub.Stub(&GetBytesBased, func(slices *ColumnSlices, rowIdx uint64, colIdx uint64) ([]byte, error) {
						return nil, moerr.NewInternalError(context.TODO(), "invalid []byte slice")
					})
					defer bhStub.Reset()
					bhStub2 := gostub.Stub(&GetStringBased, func(slices *ColumnSlices, rowIdx uint64, colIdx uint64) (string, error) {
						return "", moerr.NewInternalError(context.TODO(), "invalid []byte slice")
					})
					defer bhStub2.Reset()
				case defines.MYSQL_TYPE_DECIMAL:
					bhStub := gostub.Stub(&AppendDecimal, func(dst []byte, slices *ColumnSlices, rowIdx uint64, colIdx uint64) ([]byte, error) {
						return dst, moerr.NewInternalError(context.TODO(), "invalid decimal slice")
					})
					defer bhStub.Reset()
				case defines.MYSQL_TYPE_UUID:
					bhStub := gostub.Stub(&GetUUID, func(slices *ColumnSlices, rowIdx uint64, colIdx uint64) (string, error) {
						return "", moerr.NewInternalError(context.TODO(), "invalid uuid slice")
					})
					defer bhStub.Reset()
				case defines.MYSQL_TYPE_TINY,
					defines.MYSQL_TYPE_SHORT,
					defines.MYSQL_TYPE_INT24,
					defines.MYSQL_TYPE_LONG,
					defines.MYSQL_TYPE_YEAR,
					defines.MYSQL_TYPE_LONGLONG:
					bhStub := gostub.Stub(&GetInt64, func(slices *ColumnSlices, rowIdx uint64, colIdx uint64) (int64, error) {
						return 0, moerr.NewInternalError(context.TODO(), "invalid int64 slice")
					})
					defer bhStub.Reset()
					bhStub2 := gostub.Stub(&GetUint64, func(slices *ColumnSlices, rowIdx uint64, colIdx uint64) (uint64, error) {
						return 0, moerr.NewInternalError(context.TODO(), "invalid uint64 slice")
					})
					defer bhStub2.Reset()
				case defines.MYSQL_TYPE_VAR_STRING:
					bhStub := gostub.Stub(&GetBytesBased, func(slices *ColumnSlices, rowIdx uint64, colIdx uint64) ([]byte, error) {
						return nil, moerr.NewInternalError(context.TODO(), "invalid []byte slice")
					})
					defer bhStub.Reset()
					bhStub2 := gostub.Stub(&GetDatetime, func(slices *ColumnSlices, rowIdx uint64, colIdx uint64) (string, error) {
						return "", moerr.NewInternalError(context.TODO(), "invalid string slice")
					})
					defer bhStub2.Reset()
				case defines.MYSQL_TYPE_STRING, defines.MYSQL_TYPE_BLOB, defines.MYSQL_TYPE_TEXT, defines.MYSQL_TYPE_GEOMETRY:
					bhStub := gostub.Stub(&GetBytesBased, func(slices *ColumnSlices, rowIdx uint64, colIdx uint64) ([]byte, error) {
						return nil, moerr.NewInternalError(context.TODO(), "invalid []byte slice")
					})
					defer bhStub.Reset()
				case defines.MYSQL_TYPE_DATE:
					bhStub := gostub.Stub(&GetDate, func(slices *ColumnSlices, rowIdx uint64, colIdx uint64) (types.Date, error) {
						return types.Date(0), moerr.NewInternalError(context.TODO(), "invalid date slice")
					})
					defer bhStub.Reset()
				case defines.MYSQL_TYPE_TIME:
					bhStub2 := gostub.Stub(&GetTime, func(slices *ColumnSlices, rowIdx uint64, colIdx uint64) (string, error) {
						return "", moerr.NewInternalError(context.TODO(), "invalid string slice")
					})
					defer bhStub2.Reset()
				case defines.MYSQL_TYPE_DATETIME:
					bhStub2 := gostub.Stub(&GetDatetime, func(slices *ColumnSlices, rowIdx uint64, colIdx uint64) (string, error) {
						return "", moerr.NewInternalError(context.TODO(), "invalid string slice")
					})
					defer bhStub2.Reset()

				case defines.MYSQL_TYPE_TIMESTAMP:
					bhStub2 := gostub.Stub(&GetTimestamp, func(slices *ColumnSlices, rowIdx uint64, colIdx uint64, timeZone *time.Location) (string, error) {
						return "", moerr.NewInternalError(context.TODO(), "invalid string slice")
					})
					defer bhStub2.Reset()
					bhStub3 := gostub.Stub(&GetDatetime, func(slices *ColumnSlices, rowIdx uint64, colIdx uint64) (string, error) {
						return "", moerr.NewInternalError(context.TODO(), "invalid string slice")
					})
					defer bhStub3.Reset()
				case defines.MYSQL_TYPE_FLOAT:
					bhStub := gostub.Stub(&GetFloat32, func(slices *ColumnSlices, rowIdx uint64, colIdx uint64) (float32, error) {
						return 0, moerr.NewInternalError(context.TODO(), "invalid float32 slice")
					})
					defer bhStub.Reset()
				case defines.MYSQL_TYPE_DOUBLE:
					bhStub := gostub.Stub(&GetFloat64, func(slices *ColumnSlices, rowIdx uint64, colIdx uint64) (float64, error) {
						return 0, moerr.NewInternalError(context.TODO(), "invalid float64 slice")
					})
					defer bhStub.Reset()
				default:
					panic(fmt.Sprintf("usp %v %v", col.Name(), col.ColumnType()))
				}

				err = proto.appendResultSetBinaryRow2(mrs, colSlices, 0)
				convey.So(err, convey.ShouldNotBeNil)
			}
			fun()
		}
	})
}

// Test_appendResultSetTextRow_ScaleHandling tests that appendResultSetTextRow correctly handles scale
// for DATETIME, TIME, and TIMESTAMP types. This ensures the fix for scale handling in MySQL protocol.
func Test_appendResultSetTextRow_ScaleHandling(t *testing.T) {
	ctx := context.TODO()
	convey.Convey("appendResultSetTextRow scale handling", t, func() {
		sv, err := getSystemVariables("test/system_vars_config.toml")
		if err != nil {
			t.Error(err)
		}
		pu := config.NewParameterUnit(sv, nil, nil, nil)
		pu.SV.SkipCheckUser = true
		pu.SV.KillRountinesInterval = 0
		setSessionAlloc("", NewLeakCheckAllocator())
		setPu("", pu)
		ioses, err := NewIOSession(&testConn{}, pu, "")
		convey.ShouldBeNil(err)
		proto := NewMysqlClientProtocol("", 0, ioses, 1024, sv)

		ses := NewSession(ctx, "", proto, nil)
		proto.ses = ses

		// Test DATETIME with different scales
		convey.Convey("DATETIME scale handling", func() {
			rs := &MysqlResultSet{}
			mysqlCol := new(MysqlColumn)
			mysqlCol.SetName("datetime_col")
			mysqlCol.SetColumnType(defines.MYSQL_TYPE_DATETIME)
			mysqlCol.SetDecimal(3) // Set scale to 3
			rs.AddColumn(mysqlCol)

			dt, _ := types.ParseDatetime("2024-01-15 10:20:30.123456", 6)
			rs.AddRow([]interface{}{dt})

			// Capture the output
			var capturedValue string
			stub := gostub.Stub(&AppendStringLenEnc, func(mp *MysqlProtocolImpl, value string) error {
				capturedValue = value
				return nil
			})
			defer stub.Reset()

			err := proto.appendResultSetTextRow(rs, 0)
			convey.So(err, convey.ShouldBeNil)
			// Should format with scale 3, not 6
			convey.So(capturedValue, convey.ShouldEqual, "2024-01-15 10:20:30.123")
		})

		// Test TIME with different scales
		convey.Convey("TIME scale handling", func() {
			rs := &MysqlResultSet{}
			mysqlCol := new(MysqlColumn)
			mysqlCol.SetName("time_col")
			mysqlCol.SetColumnType(defines.MYSQL_TYPE_TIME)
			mysqlCol.SetDecimal(2) // Set scale to 2
			rs.AddColumn(mysqlCol)

			t, _ := types.ParseTime("11:22:33.123456", 6)
			rs.AddRow([]interface{}{t})

			// Capture the output
			var capturedValue string
			stub := gostub.Stub(&AppendStringLenEnc, func(mp *MysqlProtocolImpl, value string) error {
				capturedValue = value
				return nil
			})
			defer stub.Reset()

			err := proto.appendResultSetTextRow(rs, 0)
			convey.So(err, convey.ShouldBeNil)
			// Should format with scale 2, not 6
			convey.So(capturedValue, convey.ShouldEqual, "11:22:33.12")
		})

		// Test TIMESTAMP with different scales
		convey.Convey("TIMESTAMP scale handling", func() {
			// Ensure session timezone is UTC for this test
			proto.ses.SetTimeZone(time.UTC)

			rs := &MysqlResultSet{}
			mysqlCol := new(MysqlColumn)
			mysqlCol.SetName("timestamp_col")
			mysqlCol.SetColumnType(defines.MYSQL_TYPE_TIMESTAMP)
			mysqlCol.SetDecimal(4) // Set scale to 4
			rs.AddColumn(mysqlCol)

			ts, _ := types.ParseTimestamp(time.UTC, "2024-01-15 10:20:30.123456", 6)
			rs.AddRow([]interface{}{ts})

			// Capture the output
			var capturedValue string
			stub := gostub.Stub(&AppendStringLenEnc, func(mp *MysqlProtocolImpl, value string) error {
				capturedValue = value
				return nil
			})
			defer stub.Reset()

			err := proto.appendResultSetTextRow(rs, 0)
			convey.So(err, convey.ShouldBeNil)
			// Should format with scale 4, not 6, using session timezone (UTC)
			convey.So(capturedValue, convey.ShouldEqual, "2024-01-15 10:20:30.1234")
		})

		// Test TIMESTAMP timezone handling
		convey.Convey("TIMESTAMP timezone handling", func() {
			// Set session timezone to a different timezone
			loc, _ := time.LoadLocation("America/New_York") // UTC-5
			proto.ses.SetTimeZone(loc)

			rs := &MysqlResultSet{}
			mysqlCol := new(MysqlColumn)
			mysqlCol.SetName("timestamp_col")
			mysqlCol.SetColumnType(defines.MYSQL_TYPE_TIMESTAMP)
			mysqlCol.SetDecimal(0) // No fractional seconds
			rs.AddColumn(mysqlCol)

			// Create a timestamp in UTC: 2024-01-15 15:00:00 UTC
			// This should be 10:00:00 in New York (UTC-5)
			ts, _ := types.ParseTimestamp(time.UTC, "2024-01-15 15:00:00", 0)
			rs.AddRow([]interface{}{ts})

			// Capture the output
			var capturedValue string
			stub := gostub.Stub(&AppendStringLenEnc, func(mp *MysqlProtocolImpl, value string) error {
				capturedValue = value
				return nil
			})
			defer stub.Reset()

			err := proto.appendResultSetTextRow(rs, 0)
			convey.So(err, convey.ShouldBeNil)
			// Should use session timezone (New York), not UTC
			// 15:00:00 UTC = 10:00:00 EST (UTC-5)
			convey.So(capturedValue, convey.ShouldEqual, "2024-01-15 10:00:00")
		})
	})
}

// Test_appendResultSetTextRow_DateTimeCoverage tests additional branches in appendResultSetTextRow
// for MYSQL_TYPE_DATE and MYSQL_TYPE_DATETIME types.
func Test_appendResultSetTextRow_DateTimeCoverage(t *testing.T) {
	ctx := context.TODO()
	convey.Convey("appendResultSetTextRow DATE/DATETIME coverage", t, func() {
		sv, err := getSystemVariables("test/system_vars_config.toml")
		if err != nil {
			t.Error(err)
		}
		pu := config.NewParameterUnit(sv, nil, nil, nil)
		pu.SV.SkipCheckUser = true
		pu.SV.KillRountinesInterval = 0
		setSessionAlloc("", NewLeakCheckAllocator())
		setPu("", pu)
		ioses, err := NewIOSession(&testConn{}, pu, "")
		convey.ShouldBeNil(err)
		proto := NewMysqlClientProtocol("", 0, ioses, 1024, sv)

		ses := NewSession(ctx, "", proto, nil)
		proto.ses = ses

		// Test MYSQL_TYPE_DATE with types.Date value (normal case)
		convey.Convey("MYSQL_TYPE_DATE normal case", func() {
			rs := &MysqlResultSet{}
			mysqlCol := new(MysqlColumn)
			mysqlCol.SetName("date_col")
			mysqlCol.SetColumnType(defines.MYSQL_TYPE_DATE)
			rs.AddColumn(mysqlCol)

			dt, _ := types.ParseDateCast("2024-01-15")
			rs.AddRow([]interface{}{dt})

			err := proto.appendResultSetTextRow(rs, 0)
			convey.So(err, convey.ShouldBeNil)
		})

		// Test MYSQL_TYPE_DATE with wrong type (should return error)
		convey.Convey("MYSQL_TYPE_DATE wrong type", func() {
			rs := &MysqlResultSet{}
			mysqlCol := new(MysqlColumn)
			mysqlCol.SetName("date_col")
			mysqlCol.SetColumnType(defines.MYSQL_TYPE_DATE)
			rs.AddColumn(mysqlCol)

			// Add a string instead of types.Date - should fail type assertion
			rs.AddRow([]interface{}{"2024-01-15"})

			err := proto.appendResultSetTextRow(rs, 0)
			convey.So(err, convey.ShouldNotBeNil)
			convey.So(err.Error(), convey.ShouldContainSubstring, "unsupported type")
		})

		// Test MYSQL_TYPE_DATETIME with types.Datetime value (normal case)
		convey.Convey("MYSQL_TYPE_DATETIME normal case", func() {
			rs := &MysqlResultSet{}
			mysqlCol := new(MysqlColumn)
			mysqlCol.SetName("datetime_col")
			mysqlCol.SetColumnType(defines.MYSQL_TYPE_DATETIME)
			mysqlCol.SetDecimal(0)
			rs.AddColumn(mysqlCol)

			dt, _ := types.ParseDatetime("2024-01-15 10:20:30", 0)
			rs.AddRow([]interface{}{dt})

			var capturedValue string
			stub := gostub.Stub(&AppendStringLenEnc, func(mp *MysqlProtocolImpl, value string) error {
				capturedValue = value
				return nil
			})
			defer stub.Reset()

			err := proto.appendResultSetTextRow(rs, 0)
			convey.So(err, convey.ShouldBeNil)
			convey.So(capturedValue, convey.ShouldEqual, "2024-01-15 10:20:30")
		})

		// Test MYSQL_TYPE_DATETIME with wrong type (fallback to GetString)
		convey.Convey("MYSQL_TYPE_DATETIME fallback to GetString", func() {
			rs := &MysqlResultSet{}
			mysqlCol := new(MysqlColumn)
			mysqlCol.SetName("datetime_col")
			mysqlCol.SetColumnType(defines.MYSQL_TYPE_DATETIME)
			mysqlCol.SetDecimal(0)
			rs.AddColumn(mysqlCol)

			// Add a string instead of types.Datetime - should fallback to GetString
			rs.AddRow([]interface{}{"2024-01-15 10:20:30"})

			var capturedValue string
			stub := gostub.Stub(&AppendStringLenEnc, func(mp *MysqlProtocolImpl, value string) error {
				capturedValue = value
				return nil
			})
			defer stub.Reset()

			err := proto.appendResultSetTextRow(rs, 0)
			convey.So(err, convey.ShouldBeNil)
			convey.So(capturedValue, convey.ShouldEqual, "2024-01-15 10:20:30")
		})

		// Test MYSQL_TYPE_DATETIME with nil value (fallback to GetString)
		convey.Convey("MYSQL_TYPE_DATETIME nil value fallback", func() {
			rs := &MysqlResultSet{}
			mysqlCol := new(MysqlColumn)
			mysqlCol.SetName("datetime_col")
			mysqlCol.SetColumnType(defines.MYSQL_TYPE_DATETIME)
			mysqlCol.SetDecimal(0)
			rs.AddColumn(mysqlCol)

			// Add nil value - should fallback to GetString which returns empty string
			rs.AddRow([]interface{}{nil})

			// When value is nil, ColumnIsNull returns true and we skip with 0xFB
			// So this test actually tests the NULL path
			err := proto.appendResultSetTextRow(rs, 0)
			convey.So(err, convey.ShouldBeNil)
		})

		// Test MYSQL_TYPE_DATETIME with scale > 0
		convey.Convey("MYSQL_TYPE_DATETIME with scale", func() {
			rs := &MysqlResultSet{}
			mysqlCol := new(MysqlColumn)
			mysqlCol.SetName("datetime_col")
			mysqlCol.SetColumnType(defines.MYSQL_TYPE_DATETIME)
			mysqlCol.SetDecimal(6) // microsecond precision
			rs.AddColumn(mysqlCol)

			dt, _ := types.ParseDatetime("2024-01-15 10:20:30.123456", 6)
			rs.AddRow([]interface{}{dt})

			var capturedValue string
			stub := gostub.Stub(&AppendStringLenEnc, func(mp *MysqlProtocolImpl, value string) error {
				capturedValue = value
				return nil
			})
			defer stub.Reset()

			err := proto.appendResultSetTextRow(rs, 0)
			convey.So(err, convey.ShouldBeNil)
			convey.So(capturedValue, convey.ShouldEqual, "2024-01-15 10:20:30.123456")
		})

		// Test MYSQL_TYPE_TIME with types.Time value (normal case)
		convey.Convey("MYSQL_TYPE_TIME normal case", func() {
			rs := &MysqlResultSet{}
			mysqlCol := new(MysqlColumn)
			mysqlCol.SetName("time_col")
			mysqlCol.SetColumnType(defines.MYSQL_TYPE_TIME)
			mysqlCol.SetDecimal(0)
			rs.AddColumn(mysqlCol)

			t, _ := types.ParseTime("11:22:33", 0)
			rs.AddRow([]interface{}{t})

			var capturedValue string
			stub := gostub.Stub(&AppendStringLenEnc, func(mp *MysqlProtocolImpl, value string) error {
				capturedValue = value
				return nil
			})
			defer stub.Reset()

			err := proto.appendResultSetTextRow(rs, 0)
			convey.So(err, convey.ShouldBeNil)
			convey.So(capturedValue, convey.ShouldEqual, "11:22:33")
		})

		// Test MYSQL_TYPE_TIME with wrong type (fallback to GetString)
		convey.Convey("MYSQL_TYPE_TIME fallback to GetString", func() {
			rs := &MysqlResultSet{}
			mysqlCol := new(MysqlColumn)
			mysqlCol.SetName("time_col")
			mysqlCol.SetColumnType(defines.MYSQL_TYPE_TIME)
			mysqlCol.SetDecimal(0)
			rs.AddColumn(mysqlCol)

			// Add a string instead of types.Time - should fallback to GetString
			rs.AddRow([]interface{}{"11:22:33"})

			var capturedValue string
			stub := gostub.Stub(&AppendStringLenEnc, func(mp *MysqlProtocolImpl, value string) error {
				capturedValue = value
				return nil
			})
			defer stub.Reset()

			err := proto.appendResultSetTextRow(rs, 0)
			convey.So(err, convey.ShouldBeNil)
			convey.So(capturedValue, convey.ShouldEqual, "11:22:33")
		})

		// Test MYSQL_TYPE_TIMESTAMP with types.Timestamp value (normal case)
		convey.Convey("MYSQL_TYPE_TIMESTAMP normal case", func() {
			proto.ses.SetTimeZone(time.UTC)

			rs := &MysqlResultSet{}
			mysqlCol := new(MysqlColumn)
			mysqlCol.SetName("timestamp_col")
			mysqlCol.SetColumnType(defines.MYSQL_TYPE_TIMESTAMP)
			mysqlCol.SetDecimal(0)
			rs.AddColumn(mysqlCol)

			ts, _ := types.ParseTimestamp(time.UTC, "2024-01-15 10:20:30", 0)
			rs.AddRow([]interface{}{ts})

			var capturedValue string
			stub := gostub.Stub(&AppendStringLenEnc, func(mp *MysqlProtocolImpl, value string) error {
				capturedValue = value
				return nil
			})
			defer stub.Reset()

			err := proto.appendResultSetTextRow(rs, 0)
			convey.So(err, convey.ShouldBeNil)
			convey.So(capturedValue, convey.ShouldEqual, "2024-01-15 10:20:30")
		})

		// Test MYSQL_TYPE_TIMESTAMP with types.Datetime value (fallback case)
		convey.Convey("MYSQL_TYPE_TIMESTAMP with Datetime value", func() {
			rs := &MysqlResultSet{}
			mysqlCol := new(MysqlColumn)
			mysqlCol.SetName("timestamp_col")
			mysqlCol.SetColumnType(defines.MYSQL_TYPE_TIMESTAMP)
			mysqlCol.SetDecimal(0)
			rs.AddColumn(mysqlCol)

			// Add a Datetime instead of Timestamp - should use Datetime branch
			dt, _ := types.ParseDatetime("2024-01-15 10:20:30", 0)
			rs.AddRow([]interface{}{dt})

			var capturedValue string
			stub := gostub.Stub(&AppendStringLenEnc, func(mp *MysqlProtocolImpl, value string) error {
				capturedValue = value
				return nil
			})
			defer stub.Reset()

			err := proto.appendResultSetTextRow(rs, 0)
			convey.So(err, convey.ShouldBeNil)
			convey.So(capturedValue, convey.ShouldEqual, "2024-01-15 10:20:30")
		})

		// Test MYSQL_TYPE_TIMESTAMP with wrong type (fallback to GetString)
		convey.Convey("MYSQL_TYPE_TIMESTAMP fallback to GetString", func() {
			rs := &MysqlResultSet{}
			mysqlCol := new(MysqlColumn)
			mysqlCol.SetName("timestamp_col")
			mysqlCol.SetColumnType(defines.MYSQL_TYPE_TIMESTAMP)
			mysqlCol.SetDecimal(0)
			rs.AddColumn(mysqlCol)

			// Add a string instead of Timestamp - should fallback to GetString
			rs.AddRow([]interface{}{"2024-01-15 10:20:30"})

			var capturedValue string
			stub := gostub.Stub(&AppendStringLenEnc, func(mp *MysqlProtocolImpl, value string) error {
				capturedValue = value
				return nil
			})
			defer stub.Reset()

			err := proto.appendResultSetTextRow(rs, 0)
			convey.So(err, convey.ShouldBeNil)
			convey.So(capturedValue, convey.ShouldEqual, "2024-01-15 10:20:30")
		})

		// Test MYSQL_TYPE_ENUM
		convey.Convey("MYSQL_TYPE_ENUM", func() {
			rs := &MysqlResultSet{}
			mysqlCol := new(MysqlColumn)
			mysqlCol.SetName("enum_col")
			mysqlCol.SetColumnType(defines.MYSQL_TYPE_ENUM)
			rs.AddColumn(mysqlCol)

			rs.AddRow([]interface{}{"value1"})

			err := proto.appendResultSetTextRow(rs, 0)
			convey.So(err, convey.ShouldBeNil)
		})

		// Test MYSQL_TYPE_BOOL
		convey.Convey("MYSQL_TYPE_BOOL", func() {
			rs := &MysqlResultSet{}
			mysqlCol := new(MysqlColumn)
			mysqlCol.SetName("bool_col")
			mysqlCol.SetColumnType(defines.MYSQL_TYPE_BOOL)
			rs.AddColumn(mysqlCol)

			rs.AddRow([]interface{}{true})

			err := proto.appendResultSetTextRow(rs, 0)
			convey.So(err, convey.ShouldBeNil)
		})

		// Test MYSQL_TYPE_BIT
		convey.Convey("MYSQL_TYPE_BIT", func() {
			rs := &MysqlResultSet{}
			mysqlCol := new(MysqlColumn)
			mysqlCol.SetName("bit_col")
			mysqlCol.SetColumnType(defines.MYSQL_TYPE_BIT)
			mysqlCol.SetLength(8)
			rs.AddColumn(mysqlCol)

			rs.AddRow([]interface{}{uint64(255)})

			err := proto.appendResultSetTextRow(rs, 0)
			convey.So(err, convey.ShouldBeNil)
		})

		// Test MYSQL_TYPE_DECIMAL
		convey.Convey("MYSQL_TYPE_DECIMAL", func() {
			rs := &MysqlResultSet{}
			mysqlCol := new(MysqlColumn)
			mysqlCol.SetName("decimal_col")
			mysqlCol.SetColumnType(defines.MYSQL_TYPE_DECIMAL)
			rs.AddColumn(mysqlCol)

			rs.AddRow([]interface{}{"123.456"})

			err := proto.appendResultSetTextRow(rs, 0)
			convey.So(err, convey.ShouldBeNil)
		})

		// Test MYSQL_TYPE_UUID
		convey.Convey("MYSQL_TYPE_UUID", func() {
			rs := &MysqlResultSet{}
			mysqlCol := new(MysqlColumn)
			mysqlCol.SetName("uuid_col")
			mysqlCol.SetColumnType(defines.MYSQL_TYPE_UUID)
			rs.AddColumn(mysqlCol)

			rs.AddRow([]interface{}{"550e8400-e29b-41d4-a716-446655440000"})

			err := proto.appendResultSetTextRow(rs, 0)
			convey.So(err, convey.ShouldBeNil)
		})

		// Test MYSQL_TYPE_TINY
		convey.Convey("MYSQL_TYPE_TINY", func() {
			rs := &MysqlResultSet{}
			mysqlCol := new(MysqlColumn)
			mysqlCol.SetName("tiny_col")
			mysqlCol.SetColumnType(defines.MYSQL_TYPE_TINY)
			rs.AddColumn(mysqlCol)

			rs.AddRow([]interface{}{int64(127)})

			err := proto.appendResultSetTextRow(rs, 0)
			convey.So(err, convey.ShouldBeNil)
		})

		// Test MYSQL_TYPE_YEAR with zero value
		convey.Convey("MYSQL_TYPE_YEAR zero", func() {
			rs := &MysqlResultSet{}
			mysqlCol := new(MysqlColumn)
			mysqlCol.SetName("year_col")
			mysqlCol.SetColumnType(defines.MYSQL_TYPE_YEAR)
			rs.AddColumn(mysqlCol)

			rs.AddRow([]interface{}{int64(0)})

			err := proto.appendResultSetTextRow(rs, 0)
			convey.So(err, convey.ShouldBeNil)
		})

		// Test MYSQL_TYPE_YEAR with non-zero value
		convey.Convey("MYSQL_TYPE_YEAR non-zero", func() {
			rs := &MysqlResultSet{}
			mysqlCol := new(MysqlColumn)
			mysqlCol.SetName("year_col")
			mysqlCol.SetColumnType(defines.MYSQL_TYPE_YEAR)
			rs.AddColumn(mysqlCol)

			rs.AddRow([]interface{}{int64(2024)})

			err := proto.appendResultSetTextRow(rs, 0)
			convey.So(err, convey.ShouldBeNil)
		})

		// Test MYSQL_TYPE_FLOAT with float32
		convey.Convey("MYSQL_TYPE_FLOAT float32", func() {
			rs := &MysqlResultSet{}
			mysqlCol := new(MysqlColumn)
			mysqlCol.SetName("float_col")
			mysqlCol.SetColumnType(defines.MYSQL_TYPE_FLOAT)
			rs.AddColumn(mysqlCol)

			rs.AddRow([]interface{}{float32(3.14)})

			err := proto.appendResultSetTextRow(rs, 0)
			convey.So(err, convey.ShouldBeNil)
		})

		// Test MYSQL_TYPE_FLOAT with float64
		convey.Convey("MYSQL_TYPE_FLOAT float64", func() {
			rs := &MysqlResultSet{}
			mysqlCol := new(MysqlColumn)
			mysqlCol.SetName("float_col")
			mysqlCol.SetColumnType(defines.MYSQL_TYPE_FLOAT)
			rs.AddColumn(mysqlCol)

			rs.AddRow([]interface{}{float64(3.14159)})

			err := proto.appendResultSetTextRow(rs, 0)
			convey.So(err, convey.ShouldBeNil)
		})

		// Test MYSQL_TYPE_DOUBLE with float32
		convey.Convey("MYSQL_TYPE_DOUBLE float32", func() {
			rs := &MysqlResultSet{}
			mysqlCol := new(MysqlColumn)
			mysqlCol.SetName("double_col")
			mysqlCol.SetColumnType(defines.MYSQL_TYPE_DOUBLE)
			rs.AddColumn(mysqlCol)

			rs.AddRow([]interface{}{float32(3.14)})

			err := proto.appendResultSetTextRow(rs, 0)
			convey.So(err, convey.ShouldBeNil)
		})

		// Test MYSQL_TYPE_DOUBLE with float64
		convey.Convey("MYSQL_TYPE_DOUBLE float64", func() {
			rs := &MysqlResultSet{}
			mysqlCol := new(MysqlColumn)
			mysqlCol.SetName("double_col")
			mysqlCol.SetColumnType(defines.MYSQL_TYPE_DOUBLE)
			rs.AddColumn(mysqlCol)

			rs.AddRow([]interface{}{float64(3.14159265358979)})

			err := proto.appendResultSetTextRow(rs, 0)
			convey.So(err, convey.ShouldBeNil)
		})

		// Test MYSQL_TYPE_LONGLONG unsigned
		convey.Convey("MYSQL_TYPE_LONGLONG unsigned", func() {
			rs := &MysqlResultSet{}
			mysqlCol := new(MysqlColumn)
			mysqlCol.SetName("bigint_col")
			mysqlCol.SetColumnType(defines.MYSQL_TYPE_LONGLONG)
			mysqlCol.SetSigned(false) // unsigned
			rs.AddColumn(mysqlCol)

			rs.AddRow([]interface{}{uint64(18446744073709551615)})

			err := proto.appendResultSetTextRow(rs, 0)
			convey.So(err, convey.ShouldBeNil)
		})

		// Test MYSQL_TYPE_LONGLONG signed
		convey.Convey("MYSQL_TYPE_LONGLONG signed", func() {
			rs := &MysqlResultSet{}
			mysqlCol := new(MysqlColumn)
			mysqlCol.SetName("bigint_col")
			mysqlCol.SetColumnType(defines.MYSQL_TYPE_LONGLONG)
			mysqlCol.SetSigned(true) // signed
			rs.AddColumn(mysqlCol)

			rs.AddRow([]interface{}{int64(-9223372036854775808)})

			err := proto.appendResultSetTextRow(rs, 0)
			convey.So(err, convey.ShouldBeNil)
		})

		// Test MYSQL_TYPE_VARCHAR with []byte
		convey.Convey("MYSQL_TYPE_VARCHAR bytes", func() {
			rs := &MysqlResultSet{}
			mysqlCol := new(MysqlColumn)
			mysqlCol.SetName("varchar_col")
			mysqlCol.SetColumnType(defines.MYSQL_TYPE_VARCHAR)
			rs.AddColumn(mysqlCol)

			rs.AddRow([]interface{}{[]byte("hello world")})

			err := proto.appendResultSetTextRow(rs, 0)
			convey.So(err, convey.ShouldBeNil)
		})

		// Test MYSQL_TYPE_VARCHAR with string
		convey.Convey("MYSQL_TYPE_VARCHAR string", func() {
			rs := &MysqlResultSet{}
			mysqlCol := new(MysqlColumn)
			mysqlCol.SetName("varchar_col")
			mysqlCol.SetColumnType(defines.MYSQL_TYPE_VARCHAR)
			rs.AddColumn(mysqlCol)

			rs.AddRow([]interface{}{"hello world"})

			err := proto.appendResultSetTextRow(rs, 0)
			convey.So(err, convey.ShouldBeNil)
		})

		// Test MYSQL_TYPE_BLOB
		convey.Convey("MYSQL_TYPE_BLOB", func() {
			rs := &MysqlResultSet{}
			mysqlCol := new(MysqlColumn)
			mysqlCol.SetName("blob_col")
			mysqlCol.SetColumnType(defines.MYSQL_TYPE_BLOB)
			rs.AddColumn(mysqlCol)

			rs.AddRow([]interface{}{[]byte{0x01, 0x02, 0x03}})

			err := proto.appendResultSetTextRow(rs, 0)
			convey.So(err, convey.ShouldBeNil)
		})

		// TEXT-family result metadata can use the corresponding BLOB protocol
		// type. All of those variants carry the same length-encoded bytes.
		for _, tc := range []struct {
			name string
			typ  defines.MysqlType
		}{
			{name: "MYSQL_TYPE_TINY_BLOB", typ: defines.MYSQL_TYPE_TINY_BLOB},
			{name: "MYSQL_TYPE_MEDIUM_BLOB", typ: defines.MYSQL_TYPE_MEDIUM_BLOB},
			{name: "MYSQL_TYPE_LONG_BLOB", typ: defines.MYSQL_TYPE_LONG_BLOB},
		} {
			convey.Convey(tc.name, func() {
				rs := &MysqlResultSet{}
				mysqlCol := new(MysqlColumn)
				mysqlCol.SetName("text_col")
				mysqlCol.SetColumnType(tc.typ)
				rs.AddColumn(mysqlCol)

				rs.AddRow([]interface{}{[]byte("text-family value")})

				err := proto.appendResultSetTextRow(rs, 0)
				convey.So(err, convey.ShouldBeNil)
			})
		}

		// Test NULL value
		convey.Convey("NULL value", func() {
			rs := &MysqlResultSet{}
			mysqlCol := new(MysqlColumn)
			mysqlCol.SetName("nullable_col")
			mysqlCol.SetColumnType(defines.MYSQL_TYPE_VARCHAR)
			rs.AddColumn(mysqlCol)

			rs.AddRow([]interface{}{nil})

			err := proto.appendResultSetTextRow(rs, 0)
			convey.So(err, convey.ShouldBeNil)
		})
	})
}

// Test_appendResultSetBinaryRow2_DateTimeHandling tests that appendResultSetBinaryRow2 correctly handles
// DATE/DATETIME/TIMESTAMP types for TIMESTAMPADD function results in binary protocol.
// This ensures the fix for TIMESTAMPADD return type handling in binary protocol.
func Test_appendResultSetBinaryRow2_DateTimeHandling(t *testing.T) {
	ctx := context.TODO()
	convey.Convey("appendResultSetBinaryRow2 DATE/DATETIME/TIMESTAMP handling", t, func() {
		sv, err := getSystemVariables("test/system_vars_config.toml")
		if err != nil {
			t.Error(err)
		}
		pu := config.NewParameterUnit(sv, nil, nil, nil)
		pu.SV.SkipCheckUser = true
		pu.SV.KillRountinesInterval = 0
		setSessionAlloc("", NewLeakCheckAllocator())
		setPu("", pu)
		ioses, err := NewIOSession(&testConn{}, pu, "")
		convey.ShouldBeNil(err)
		proto := NewMysqlClientProtocol("", 0, ioses, 1024, sv)

		ses := NewSession(ctx, "", proto, nil)
		proto.ses = ses

		proc := testutil.NewProcess(t)

		// Test DATETIME column with DATE type (TIMESTAMPADD with DATE input + date unit)
		convey.Convey("MYSQL_TYPE_DATETIME with DATE type", func() {
			rs := &MysqlResultSet{}
			mysqlCol := new(MysqlColumn)
			mysqlCol.SetName("datetime_col")
			mysqlCol.SetColumnType(defines.MYSQL_TYPE_DATETIME)
			mysqlCol.SetDecimal(0)
			rs.AddColumn(mysqlCol)

			// Create a batch with DATE type vector
			bat := batch.NewWithSize(1)
			bat.Vecs[0] = vector.NewVec(types.New(types.T_date, 0, 0), proc.Mp())
			date := types.Date(types.DateFromCalendar(2024, 1, 15))
			vector.AppendFixed(bat.Vecs[0], date, false, proc.Mp())
			bat.SetRowCount(1)

			colSlices := &ColumnSlices{
				ctx:             ctx,
				colIdx2SliceIdx: make([]int, len(bat.Vecs)),
				dataSet:         bat,
			}
			defer colSlices.Close()
			err = convertBatchToSlices(ctx, ses, bat, colSlices)
			convey.So(err, convey.ShouldBeNil)

			err := proto.appendResultSetBinaryRow2(rs, colSlices, 0)
			convey.So(err, convey.ShouldBeNil)
		})

		// Test DATETIME column with DATETIME type (TIMESTAMPADD with DATE input + time unit)
		convey.Convey("MYSQL_TYPE_DATETIME with DATETIME type", func() {
			rs := &MysqlResultSet{}
			mysqlCol := new(MysqlColumn)
			mysqlCol.SetName("datetime_col")
			mysqlCol.SetColumnType(defines.MYSQL_TYPE_DATETIME)
			mysqlCol.SetDecimal(0)
			rs.AddColumn(mysqlCol)

			// Create a batch with DATETIME type vector
			bat := batch.NewWithSize(1)
			bat.Vecs[0] = vector.NewVec(types.New(types.T_datetime, 0, 0), proc.Mp())
			dt, _ := types.ParseDatetime("2024-01-15 10:20:30", 0)
			vector.AppendFixed(bat.Vecs[0], dt, false, proc.Mp())
			bat.SetRowCount(1)

			colSlices := &ColumnSlices{
				ctx:             ctx,
				colIdx2SliceIdx: make([]int, len(bat.Vecs)),
				dataSet:         bat,
			}
			defer colSlices.Close()
			err = convertBatchToSlices(ctx, ses, bat, colSlices)
			convey.So(err, convey.ShouldBeNil)

			err := proto.appendResultSetBinaryRow2(rs, colSlices, 0)
			convey.So(err, convey.ShouldBeNil)
		})

		// Test TIMESTAMP column with DATE type (TIMESTAMPADD with DATE input + date unit)
		convey.Convey("MYSQL_TYPE_TIMESTAMP with DATE type", func() {
			rs := &MysqlResultSet{}
			mysqlCol := new(MysqlColumn)
			mysqlCol.SetName("timestamp_col")
			mysqlCol.SetColumnType(defines.MYSQL_TYPE_TIMESTAMP)
			mysqlCol.SetDecimal(0)
			rs.AddColumn(mysqlCol)

			// Create a batch with DATE type vector
			bat := batch.NewWithSize(1)
			bat.Vecs[0] = vector.NewVec(types.New(types.T_date, 0, 0), proc.Mp())
			date := types.Date(types.DateFromCalendar(2024, 1, 15))
			vector.AppendFixed(bat.Vecs[0], date, false, proc.Mp())
			bat.SetRowCount(1)

			colSlices := &ColumnSlices{
				ctx:             ctx,
				colIdx2SliceIdx: make([]int, len(bat.Vecs)),
				dataSet:         bat,
			}
			defer colSlices.Close()
			err = convertBatchToSlices(ctx, ses, bat, colSlices)
			convey.So(err, convey.ShouldBeNil)

			err := proto.appendResultSetBinaryRow2(rs, colSlices, 0)
			convey.So(err, convey.ShouldBeNil)
		})

		// Test TIMESTAMP column with TIMESTAMP type
		convey.Convey("MYSQL_TYPE_TIMESTAMP with TIMESTAMP type", func() {
			rs := &MysqlResultSet{}
			mysqlCol := new(MysqlColumn)
			mysqlCol.SetName("timestamp_col")
			mysqlCol.SetColumnType(defines.MYSQL_TYPE_TIMESTAMP)
			mysqlCol.SetDecimal(0)
			rs.AddColumn(mysqlCol)

			// Create a batch with TIMESTAMP type vector
			bat := batch.NewWithSize(1)
			bat.Vecs[0] = vector.NewVec(types.New(types.T_timestamp, 0, 0), proc.Mp())
			ts, _ := types.ParseTimestamp(time.UTC, "2024-01-15 10:20:30", 0)
			vector.AppendFixed(bat.Vecs[0], ts, false, proc.Mp())
			bat.SetRowCount(1)

			colSlices := &ColumnSlices{
				ctx:             ctx,
				colIdx2SliceIdx: make([]int, len(bat.Vecs)),
				dataSet:         bat,
			}
			defer colSlices.Close()
			err = convertBatchToSlices(ctx, ses, bat, colSlices)
			convey.So(err, convey.ShouldBeNil)

			err := proto.appendResultSetBinaryRow2(rs, colSlices, 0)
			convey.So(err, convey.ShouldBeNil)
		})

		// Test DATETIME column with DATETIME type having fractional seconds
		convey.Convey("MYSQL_TYPE_DATETIME with DATETIME type (with microseconds)", func() {
			rs := &MysqlResultSet{}
			mysqlCol := new(MysqlColumn)
			mysqlCol.SetName("datetime_col")
			mysqlCol.SetColumnType(defines.MYSQL_TYPE_DATETIME)
			mysqlCol.SetDecimal(6) // Microsecond precision
			rs.AddColumn(mysqlCol)

			// Create a batch with DATETIME type vector (with microseconds)
			bat := batch.NewWithSize(1)
			bat.Vecs[0] = vector.NewVec(types.New(types.T_datetime, 0, 6), proc.Mp())
			dt, _ := types.ParseDatetime("2024-01-15 10:20:30.123456", 6)
			vector.AppendFixed(bat.Vecs[0], dt, false, proc.Mp())
			bat.SetRowCount(1)

			colSlices := &ColumnSlices{
				ctx:             ctx,
				colIdx2SliceIdx: make([]int, len(bat.Vecs)),
				dataSet:         bat,
			}
			defer colSlices.Close()
			err = convertBatchToSlices(ctx, ses, bat, colSlices)
			convey.So(err, convey.ShouldBeNil)

			err := proto.appendResultSetBinaryRow2(rs, colSlices, 0)
			convey.So(err, convey.ShouldBeNil)
		})
	})
}

func TestBinaryProtocolZeroTemporalEncoding(t *testing.T) {
	sv, err := getSystemVariables("test/system_vars_config.toml")
	require.NoError(t, err)
	pu := config.NewParameterUnit(sv, nil, nil, nil)
	pu.SV.SkipCheckUser = true
	pu.SV.KillRountinesInterval = 0
	setSessionAlloc("", NewLeakCheckAllocator())
	setPu("", pu)
	tc := &testConn{}
	ioses, err := NewIOSession(tc, pu, "")
	require.NoError(t, err)
	proto := NewMysqlClientProtocol("", 0, ioses, 1024, sv)

	encode := func(t *testing.T, appendValue func() error) []byte {
		t.Helper()
		tc.data = tc.data[:0]
		require.NoError(t, proto.beginPacket())
		require.NoError(t, appendValue())
		require.NoError(t, proto.finishedPacket())
		require.NoError(t, proto.flush())
		require.Greater(t, len(tc.data), 4)
		payloadLen := int(uint32(tc.data[0]) | uint32(tc.data[1])<<8 | uint32(tc.data[2])<<16)
		payload := tc.data[4:]
		require.Len(t, payload, payloadLen)
		return payload
	}

	t.Run("zero date uses zero-length encoding", func(t *testing.T) {
		require.Equal(t, []byte{0}, encode(t, func() error {
			return proto.appendDate(types.ZeroDate)
		}))
	})

	t.Run("minimum date keeps its calendar fields", func(t *testing.T) {
		require.Equal(t, []byte{4, 1, 0, 1, 1}, encode(t, func() error {
			return proto.appendDate(types.Date(0))
		}))
	})

	t.Run("zero datetime uses zero-length encoding", func(t *testing.T) {
		require.Equal(t, []byte{0}, encode(t, func() error {
			return proto.appendDatetime(types.ZeroDatetime)
		}))
	})

	t.Run("minimum datetime keeps its calendar fields", func(t *testing.T) {
		require.Equal(t, []byte{4, 1, 0, 1, 1}, encode(t, func() error {
			return proto.appendDatetime(types.Datetime(0))
		}))
	})
}

// Test_appendResultSetBinaryRow2_TimeMicroseconds asserts the exact wire bytes of a
// binary-protocol row containing a TIME value followed by another column. The TIME
// microsecond part must occupy exactly 4 bytes; writing more shifts every later
// column of the row when the client decodes it.
func Test_appendResultSetBinaryRow2_TimeMicroseconds(t *testing.T) {
	ctx := context.TODO()
	convey.Convey("binary TIME keeps following columns aligned", t, func() {
		sv, err := getSystemVariables("test/system_vars_config.toml")
		if err != nil {
			t.Error(err)
		}
		pu := config.NewParameterUnit(sv, nil, nil, nil)
		pu.SV.SkipCheckUser = true
		pu.SV.KillRountinesInterval = 0
		setSessionAlloc("", NewLeakCheckAllocator())
		setPu("", pu)
		tc := &testConn{}
		ioses, err := NewIOSession(tc, pu, "")
		convey.So(err, convey.ShouldBeNil)
		proto := NewMysqlClientProtocol("", 0, ioses, 1024, sv)

		ses := NewSession(ctx, "", proto, nil)
		proto.ses = ses

		proc := testutil.NewProcess(t)

		const maxUint64 = uint64(18446744073709551615)

		// buildRow encodes one binary row of (time(6), bigint unsigned) and
		// returns the packet payload.
		buildRow := func(timeStr string) []byte {
			rs := &MysqlResultSet{}
			timeCol := new(MysqlColumn)
			timeCol.SetName("tm")
			timeCol.SetColumnType(defines.MYSQL_TYPE_TIME)
			timeCol.SetDecimal(6)
			rs.AddColumn(timeCol)
			uCol := new(MysqlColumn)
			uCol.SetName("u")
			uCol.SetColumnType(defines.MYSQL_TYPE_LONGLONG)
			uCol.SetSigned(false)
			rs.AddColumn(uCol)

			bat := batch.NewWithSize(2)
			bat.Vecs[0] = vector.NewVec(types.New(types.T_time, 0, 6), proc.Mp())
			tm, err := types.ParseTime(timeStr, 6)
			convey.So(err, convey.ShouldBeNil)
			convey.So(vector.AppendFixed(bat.Vecs[0], tm, false, proc.Mp()), convey.ShouldBeNil)
			bat.Vecs[1] = vector.NewVec(types.New(types.T_uint64, 0, 0), proc.Mp())
			convey.So(vector.AppendFixed(bat.Vecs[1], maxUint64, false, proc.Mp()), convey.ShouldBeNil)
			bat.SetRowCount(1)

			colSlices := &ColumnSlices{
				ctx:             ctx,
				colIdx2SliceIdx: make([]int, len(bat.Vecs)),
				dataSet:         bat,
			}
			defer colSlices.Close()
			err = convertBatchToSlices(ctx, ses, bat, colSlices)
			convey.So(err, convey.ShouldBeNil)

			tc.data = tc.data[:0]
			err = proto.appendResultSetBinaryRow2(rs, colSlices, 0)
			convey.So(err, convey.ShouldBeNil)
			err = proto.flush()
			convey.So(err, convey.ShouldBeNil)

			// strip the 4-byte packet header
			convey.So(len(tc.data), convey.ShouldBeGreaterThan, 4)
			payloadLen := int(uint32(tc.data[0]) | uint32(tc.data[1])<<8 | uint32(tc.data[2])<<16)
			payload := tc.data[4:]
			convey.So(len(payload), convey.ShouldEqual, payloadLen)
			return payload
		}

		convey.Convey("nonzero microseconds", func() {
			payload := buildRow("10:20:30.123456")
			// OK header + null bitmap, then the two column values
			convey.So(payload[0], convey.ShouldEqual, 0x00)
			body := payload[2:]
			// TIME: 1-byte length(12) + sign(1) + days(4) + hms(3) + micros(4),
			// then bigint unsigned as 8 bytes
			convey.So(int(body[0]), convey.ShouldEqual, 12)
			convey.So(len(body), convey.ShouldEqual, 1+12+8)
			convey.So(binary.LittleEndian.Uint32(body[9:13]), convey.ShouldEqual, uint32(123456))
			convey.So(binary.LittleEndian.Uint64(body[13:21]), convey.ShouldEqual, maxUint64)
		})

		convey.Convey("zero microseconds", func() {
			payload := buildRow("10:20:30")
			convey.So(payload[0], convey.ShouldEqual, 0x00)
			body := payload[2:]
			// TIME: 1-byte length(8) + sign(1) + days(4) + hms(3)
			convey.So(int(body[0]), convey.ShouldEqual, 8)
			convey.So(len(body), convey.ShouldEqual, 1+8+8)
			convey.So(binary.LittleEndian.Uint64(body[9:17]), convey.ShouldEqual, maxUint64)
		})

		convey.Convey("zero time value", func() {
			payload := buildRow("00:00:00")
			convey.So(payload[0], convey.ShouldEqual, 0x00)
			body := payload[2:]
			// TIME: single zero length byte
			convey.So(int(body[0]), convey.ShouldEqual, 0)
			convey.So(len(body), convey.ShouldEqual, 1+8)
			convey.So(binary.LittleEndian.Uint64(body[1:9]), convey.ShouldEqual, maxUint64)
		})

		convey.Convey("negative time with days and microseconds", func() {
			payload := buildRow("-25:20:30.123456")
			convey.So(payload[0], convey.ShouldEqual, 0x00)
			body := payload[2:]
			convey.So(int(body[0]), convey.ShouldEqual, 12)
			convey.So(len(body), convey.ShouldEqual, 1+12+8)
			convey.So(int(body[1]), convey.ShouldEqual, 1) // negative sign
			convey.So(binary.LittleEndian.Uint32(body[2:6]), convey.ShouldEqual, uint32(1))
			convey.So(int(body[6]), convey.ShouldEqual, 1) // 25h -> 1d 1h
			convey.So(binary.LittleEndian.Uint32(body[9:13]), convey.ShouldEqual, uint32(123456))
			convey.So(binary.LittleEndian.Uint64(body[13:21]), convey.ShouldEqual, maxUint64)
		})

		convey.Convey("negative time with days but zero microseconds", func() {
			payload := buildRow("-25:20:30")
			convey.So(payload[0], convey.ShouldEqual, 0x00)
			body := payload[2:]
			// length(8) path: sign(1) + days(4) + hms(3)
			convey.So(int(body[0]), convey.ShouldEqual, 8)
			convey.So(len(body), convey.ShouldEqual, 1+8+8)
			convey.So(int(body[1]), convey.ShouldEqual, 1) // negative sign
			convey.So(binary.LittleEndian.Uint32(body[2:6]), convey.ShouldEqual, uint32(1))
			convey.So(int(body[6]), convey.ShouldEqual, 1) // 25h -> 1d 1h
			convey.So(binary.LittleEndian.Uint64(body[9:17]), convey.ShouldEqual, maxUint64)
		})
	})
}

// Test_readTime_advancesPastMicroseconds asserts that decoding a length-12 binary
// TIME parameter consumes its 4 microsecond bytes, so following parameters are
// parsed from the right offset.
func Test_readTime_advancesPastMicroseconds(t *testing.T) {
	convey.Convey("readTime consumes the microsecond bytes", t, func() {
		sv, err := getSystemVariables("test/system_vars_config.toml")
		if err != nil {
			t.Error(err)
		}
		pu := config.NewParameterUnit(sv, nil, nil, nil)
		pu.SV.SkipCheckUser = true
		pu.SV.KillRountinesInterval = 0
		setSessionAlloc("", NewLeakCheckAllocator())
		setPu("", pu)
		ioses, err := NewIOSession(&testConn{}, pu, "")
		convey.So(err, convey.ShouldBeNil)
		proto := NewMysqlClientProtocol("", 0, ioses, 1024, sv)

		// sign(1) + days(4) + hms(3) + micros(4), followed by one extra byte that
		// belongs to the next parameter
		data := []byte{0, 0, 0, 0, 0, 10, 20, 30, 0x40, 0xE2, 0x01, 0x00, 0x63}

		convey.Convey("length 12", func() {
			pos, val, ok := proto.readTime(data, 0, 12)
			convey.So(ok, convey.ShouldBeTrue)
			convey.So(val, convey.ShouldEqual, "10:20:30.123456")
			convey.So(pos, convey.ShouldEqual, 12)
		})

		convey.Convey("length 8", func() {
			pos, val, ok := proto.readTime(data, 0, 8)
			convey.So(ok, convey.ShouldBeTrue)
			convey.So(val, convey.ShouldEqual, "10:20:30")
			convey.So(pos, convey.ShouldEqual, 8)
		})

		convey.Convey("day is normalized to total hours", func() {
			dayData := []byte{0, 1, 0, 0, 0, 2, 3, 4}
			pos, val, ok := proto.readTime(dayData, 0, 8)
			convey.So(ok, convey.ShouldBeTrue)
			convey.So(val, convey.ShouldEqual, "26:03:04")
			convey.So(pos, convey.ShouldEqual, 8)
		})

		convey.Convey("negative day and microseconds", func() {
			negativeData := []byte{1, 1, 0, 0, 0, 2, 3, 4, 0x20, 0xa1, 0x07, 0x00}
			pos, val, ok := proto.readTime(negativeData, 0, 12)
			convey.So(ok, convey.ShouldBeTrue)
			convey.So(val, convey.ShouldEqual, "-26:03:04.500000")
			convey.So(pos, convey.ShouldEqual, 12)
		})

		convey.Convey("truncated at microsecond boundary", func() {
			_, _, ok := proto.readTime(data[:9], 0, 12)
			convey.So(ok, convey.ShouldBeFalse)
		})

		convey.Convey("empty data", func() {
			_, _, ok := proto.readTime(nil, 0, 12)
			convey.So(ok, convey.ShouldBeFalse)
		})

		convey.Convey("truncated before day", func() {
			_, _, ok := proto.readTime(data[:2], 0, 8)
			convey.So(ok, convey.ShouldBeFalse)
		})

		convey.Convey("truncated at hms boundary", func() {
			_, _, ok := proto.readTime(data[:5], 0, 8)
			convey.So(ok, convey.ShouldBeFalse)
		})
	})
}

// installTestTypedPrepareParams installs the typed parameter values a
// binary-protocol EXECUTE derives from its bindings: parameter i is parsed
// from the TEXT transport as typs[i].
func installTestTypedPrepareParams(t *testing.T, proc *process.Process, typs ...types.Type) {
	t.Helper()
	bindings := make([]plan.PreparedSourceBinding, len(typs))
	for i, typ := range typs {
		bindings[i] = plan.PreparedSourceBinding{Position: int32(i), Type: typ}
	}
	require.NoError(t, installTypedPrepareParams(proc, bindings, nil))
	for i := range typs {
		require.NotNil(t, proc.GetTypedPrepareParam(i), "parameter %d must carry a typed value", i)
	}
}

// buildFixedExecutePacket builds a one-parameter COM_STMT_EXECUTE packet whose
// value is the little-endian fixed-width encoding of tp.
func buildFixedExecutePacket(tp defines.MysqlType, unsigned bool, value []byte) []byte {
	flag := byte(0)
	if unsigned {
		flag = 0x80
	}
	data := make([]byte, 0, 9+len(value))
	data = append(data, 0, 1, 0, 0, 0, 0, 1, byte(tp), flag)
	return append(data, value...)
}

// Integer-domain wire types that are not plain integers (BIT, YEAR) and the
// TINY 0/1 and DOUBLE packets that reach the planner as a Boolean or a float
// keep the validation their wire text had: pagination and window offsets
// (checked before planning, as EXECUTE does) and SRID (checked while the plan
// is filled) accept them.
func TestParseExecuteDataNativeValuesKeepValidation(t *testing.T) {
	le64 := func(v uint64) []byte { return binary.LittleEndian.AppendUint64(nil, v) }
	le16 := func(v uint16) []byte { return binary.LittleEndian.AppendUint16(nil, v) }
	decimal := func(text string) []byte {
		return buildFixedExecutePacket(defines.MYSQL_TYPE_NEWDECIMAL, false, append([]byte{byte(len(text))}, text...))
	}
	const srid = "select st_srid(st_geomfromtext('POINT(1 1)'), ?)"
	for _, tc := range []struct {
		name    string
		sql     string
		packet  []byte
		fill    bool
		fillErr bool
	}{
		{"BIT LIMIT", "select 1 limit ?", buildFixedExecutePacket(defines.MYSQL_TYPE_BIT, true, le64(1)), false, false},
		{"YEAR OFFSET", "select 1 limit 1 offset ?", buildFixedExecutePacket(defines.MYSQL_TYPE_YEAR, true, le16(0)), false, false},
		{"BIT LAG", "select lag(a, ?) over (order by a) from (select 1 as a) t", buildFixedExecutePacket(defines.MYSQL_TYPE_BIT, true, le64(1)), false, false},
		{"YEAR NTH_VALUE", "select nth_value(a, ?) over (order by a) from (select 1 as a) t", buildFixedExecutePacket(defines.MYSQL_TYPE_YEAR, true, le16(1)), false, false},
		{"TINY 1 SRID", "select st_srid(st_geomfromtext('POINT(1 1)'), ?)", buildTinyExecutePacket(1, false), true, false},
		{"DOUBLE 1.0 SRID", "select st_srid(st_geomfromtext('POINT(1 1)'), ?)", buildFixedExecutePacket(defines.MYSQL_TYPE_DOUBLE, false, le64(math.Float64bits(1))), true, false},
		// A DECIMAL reaches the planner as its canonical lexeme, which spells
		// 10 as 1e1; the SRID check still reads the wire's integer.
		{"NEWDECIMAL 10 SRID", srid, decimal("10"), true, false},
		{"NEWDECIMAL 11 SRID", srid, decimal("11"), true, false},
		{"NEWDECIMAL 10.0 SRID", srid, decimal("10.0"), true, true},
		{"NEWDECIMAL 1.5 SRID", srid, decimal("1.5"), true, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.TODO()
			proto, proc, prepareStmt := newBinaryPrepareProtocolTestCase(t, tc.sql)
			defer prepareStmt.clearBinaryParamState(proc)
			require.NoError(t, proto.ParseExecuteData(ctx, proc, prepareStmt, tc.packet, 0))
			proc.SetPrepareParamsWithIsBin(prepareStmt.params, []bool{false})
			values, err := preparedParamValues(proc, nil, prepareStmt.ParamTypes,
				[]types.StringConversionKind{binaryProtocolPrepareParamKind(
					defines.MysqlType(prepareStmt.ParamTypes[0]), prepareStmt.ParamTypes[1]&0x80 != 0,
					[]byte(prepareStmt.params.GetStringAt(0)))})
			require.NoError(t, err)
			preparePlan := prepareStmt.PreparePlan.GetDcl().GetPrepare().Plan
			require.NoError(t, plan.ValidatePreparedWindowParams(ctx, preparePlan, values))
			require.NoError(t, plan.ValidatePreparedPaginationParams(ctx, preparePlan, values))
			if tc.fill {
				_, _, err = plan.FillValuesOfParamsInPlanWithPreparedNumericOverload(ctx, preparePlan, values)
				if tc.fillErr {
					require.ErrorContains(t, err, "SRID should be an integer")
				} else {
					require.NoError(t, err)
				}
			}
		})
	}
}

// COM_STMT_RESET drops the previous execution's planner values, which can hold
// a large string payload, while the statement stays executable.
func TestPrepareStmtResetDropsPlannerParamValues(t *testing.T) {
	_, _, prepareStmt := newBinaryPrepareProtocolTestCase(t, "select ?")
	prepareStmt.paramValues.Reset(1)
	ref := prepareStmt.paramValues.Ref(0)
	*ref = plan.ParamValue{Value: strings.Repeat("x", 1<<20)}
	prepareStmt.resetBinaryParamState()
	require.Equal(t, plan.ParamValue{}, *ref)
	again := prepareStmt.paramValues.Reset(1)
	require.Same(t, ref, again[0], "the storage is reused by the next execution")
}
