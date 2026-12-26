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
	"bufio"
	"bytes"
	"context"
	"crypto/sha1"
	"encoding/hex"
	"fmt"
	"maps"
	"math"
	"math/rand"
	"net"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
	"unicode"

	"go.uber.org/zap"
	"golang.org/x/exp/slices"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	commonutil "github.com/matrixorigin/matrixone/pkg/common/util"
	"github.com/matrixorigin/matrixone/pkg/config"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/defines"
	"github.com/matrixorigin/matrixone/pkg/logutil"
	planPb "github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/pb/proxy"
	"github.com/matrixorigin/matrixone/pkg/perfcounter"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect/mysql"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	"github.com/matrixorigin/matrixone/pkg/sql/util"
	v2 "github.com/matrixorigin/matrixone/pkg/util/metric/v2"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
)

// DefaultCapability means default capabilities of the server
var DefaultCapability = CLIENT_LONG_PASSWORD |
	CLIENT_FOUND_ROWS |
	CLIENT_LONG_FLAG |
	CLIENT_CONNECT_WITH_DB |
	CLIENT_LOCAL_FILES |
	CLIENT_PROTOCOL_41 |
	CLIENT_INTERACTIVE |
	CLIENT_TRANSACTIONS |
	CLIENT_SECURE_CONNECTION |
	CLIENT_MULTI_STATEMENTS |
	CLIENT_MULTI_RESULTS |
	CLIENT_PS_MULTI_RESULTS |
	CLIENT_PLUGIN_AUTH |
	CLIENT_PLUGIN_AUTH_LENENC_CLIENT_DATA |
	CLIENT_DEPRECATE_EOF |
	CLIENT_CONNECT_ATTRS

// DefaultClientConnStatus default server status
var DefaultClientConnStatus = SERVER_STATUS_AUTOCOMMIT

var serverVersion atomic.Value

const defaultSaltReadTimeout = time.Millisecond * 200

const charsetBinary = 0x3f
const charsetVarchar = 0x21
const utf8MaxBytesPerCharacter = 3
const utf8mb4MaxBytesPerCharacter = 4
const boolColumnLength = 1

func init() {
	serverVersion.Store("1.3.0")
}

func InitServerVersion(v string) {
	if len(v) > 0 {
		switch v[0] {
		case 'v': // format 'v1.1.1'
			v = v[1:]
			serverVersion.Store(v)
		default:
			vv := []byte(v)
			for i := 0; i < len(vv); i++ {
				if !unicode.IsDigit(rune(vv[i])) && vv[i] != '.' {
					vv = append(vv[:i], vv[i+1:]...)
					i--
				}
			}
			serverVersion.Store(string(vv))
		}
	} else {
		serverVersion.Store("1.3.0")
	}
}

const (
	clientProtocolVersion uint8 = 10

	/**
	An answer talks about the charset utf8mb4.
	https://stackoverflow.com/questions/766809/whats-the-difference-between-utf8-general-ci-and-utf8-unicode-ci
	It recommends the charset utf8mb4_0900_ai_ci.
	Maybe we can support utf8mb4_0900_ai_ci in the future.

	A concise research in the Mysql 8.0.23.

	the charset in sever level
	======================================

	mysql> show variables like 'character_set_server';
	+----------------------+---------+
	| Variable_name        | Value   |
	+----------------------+---------+
	| character_set_server | utf8mb4 |
	+----------------------+---------+

	mysql> show variables like 'collation_server';
	+------------------+--------------------+
	| Variable_name    | Value              |
	+------------------+--------------------+
	| collation_server | utf8mb4_0900_ai_ci |
	+------------------+--------------------+

	the charset in database level
	=====================================
	mysql> show variables like 'character_set_database';
	+------------------------+---------+
	| Variable_name          | Value   |
	+------------------------+---------+
	| character_set_database | utf8mb4 |
	+------------------------+---------+

	mysql> show variables like 'collation_database';
	+--------------------+--------------------+
	| Variable_name      | Value              |
	+--------------------+--------------------+
	| collation_database | utf8mb4_0900_ai_ci |
	+--------------------+--------------------+

	*/
	// DefaultCollationID is utf8mb4_bin(46)
	utf8mb4BinCollationID uint8 = 46

	Utf8mb4CollationID        uint8 = 45
	utf8UnicodeCollationID    uint8 = 192
	utf8mb4UnicodeCollationID uint8 = 224

	AuthNativePassword string = "mysql_native_password"

	//the length of the mysql protocol header
	HeaderLengthOfTheProtocol int = 4
	HeaderOffset              int = 0

	// MaxPayloadSize If the payload is larger than or equal to 2^24−1 bytes the length is set to 2^24−1 (ff ff ff)
	//and additional packets are sent with the rest of the payload until the payload of a packet
	//is less than 2^24−1 bytes.
	MaxPayloadSize uint32 = (1 << 24) - 1

	// DefaultMySQLState is the default state of the mySQL
	DefaultMySQLState string = "HY000"
)

var (
	gIO = NewIOPackage(true)
)

var _ MysqlRrWr = &MysqlProtocolImpl{}

type debugStats struct {
	writeCount uint64
	// record 2 cases data, all belong to flush op.
	// 1) MysqlProtocolImpl.flushOutBuffer do flush buffer op
	// 2) MysqlProtocolImpl.writePackets do write with goetty.WriteOptions{Flush: true}
	writeBytes uint64
}

func (ds *debugStats) resetStats() {
	ds.writeCount = 0
	ds.writeBytes = 0
}

func (ds *debugStats) String() string {
	if ds.writeCount <= 0 {
		ds.writeCount = 1
	}
	return fmt.Sprintf(
		"writeCount %v \n"+
			"writeBytes %v %v MB\n",
		ds.writeCount,
		ds.writeBytes, ds.writeBytes/(1024*1024.0),
	)
}

func (ds *debugStats) AddFlushBytes(b uint64) {
	ds.writeBytes += b
}

type MysqlProtocolImpl struct {
	m sync.Mutex

	sid string

	io IOPackage

	tcpConn *Conn

	quit atomic.Bool

	//random bytes
	salt []byte

	//the id of the connection
	connectionID uint32

	// whether the handshake succeeded
	established atomic.Bool

	// whether the tls handshake succeeded
	tlsEstablished atomic.Bool

	//The sequence-id is incremented with each packet and may wrap around.
	//It starts at 0 and is reset to 0 when a new command begins in the Command Phase.
	sequenceId atomic.Uint32

	ctx context.Context

	//joint capability shared by the server and the client
	capability uint32
	// The Proxy cache and migration handshake use the original bit.
	loginMultiStatements uint32

	//collation id
	collationID int

	//collation name
	collationName string

	//character set
	charset string

	//max packet size of the client
	maxClientPacketSize uint32

	//the user of the client
	username atomic.Value

	// opaque authentication response data generated by Authentication Method
	// indicated by the plugin name field.
	authResponse []byte

	//the default database for the client
	database atomic.Value

	// Connection attributes are key-value pairs that application programs
	// can pass to the server at connect time.
	connectAttrs map[string]string

	//for debug
	debugStats

	//for converting the data into string
	strconvBuffer []byte

	//for encoding the length into bytes
	lenEncBuffer []byte

	//for encoding the null bytes in binary row
	binaryNullBuffer []byte

	SV *config.FrontendParameters

	ses *Session

	// authString is the authentication string which is stored in mysql.user
	// table. It is cached here to send it proxy when proxy tries to reuse
	// a connection and do the authentication.
	authString []byte

	//for encoding the date into bytes
	dateEncBuffer []byte
}

func (mp *MysqlProtocolImpl) GetStr(id PropertyID) string {
	switch id {
	case USERNAME:
		return mp.GetUserName()
	case DBNAME:
		return mp.GetDatabaseName()
	case AuthString:
		return string(mp.GetAuthString())
	case PEER:
		return mp.Peer()
	}
	return ""
}

func (mp *MysqlProtocolImpl) SetStr(id PropertyID, val string) {
	switch id {
	case USERNAME:
		mp.SetUserName(val)
	case DBNAME:
		mp.SetDatabaseName(val)
	}
}

func (mp *MysqlProtocolImpl) SetU32(id PropertyID, v uint32) {
	switch id {
	case CONNID:
		mp.connectionID = v
	case CAPABILITY:
		mp.SetCapability(v)
	default:
	}
}

func (mp *MysqlProtocolImpl) GetU32(id PropertyID) uint32 {
	switch id {
	case CONNID:
		return mp.ConnectionID()
	case CAPABILITY:
		return mp.GetCapability()
	}
	return math.MaxUint32
}

func (mp *MysqlProtocolImpl) SetU8(id PropertyID, val uint8) {
	switch id {
	case SEQUENCEID:
		mp.SetSequenceID(val)
	}
}

func (mp *MysqlProtocolImpl) GetU8(id PropertyID) uint8 {
	switch id {
	case SEQUENCEID:
		return mp.GetSequenceId()
	}
	return 0
}

func (mp *MysqlProtocolImpl) SetBool(id PropertyID, val bool) {
	switch id {
	case ESTABLISHED:
		if val {
			mp.SetEstablished()
		}
	case TLS_ESTABLISHED:
		if val {
			mp.SetTlsEstablished()
		}
	}
}

func (mp *MysqlProtocolImpl) GetBool(id PropertyID) bool {
	switch id {
	case ESTABLISHED:
		return mp.IsEstablished()
	case TLS_ESTABLISHED:
		return mp.IsTlsEstablished()
	}
	return false
}

func (mp *MysqlProtocolImpl) Write(execCtx *ExecCtx, crs *perfcounter.CounterSet, bat *batch.Batch) error {
	n := bat.RowCount()
	//TODO: remove this MRS here
	//Create a new temporary result set per pipeline thread.
	mrs := MysqlResultSet{}
	//Warning: Don't change ResultColumns in this.
	//Reference the shared ResultColumns of the session among multi-thread.
	sesMrs := execCtx.ses.GetMysqlResultSet()
	mrs.Columns = sesMrs.Columns

	ses := execCtx.ses.(*Session)
	isShowTableStatus := ses.GetShowStmtType() == ShowTableStatus

	// Only SHOW TABLE STATUS goes through a row of values, reused for each row.
	// Every other statement encodes the cells of the batch directly.
	if isShowTableStatus {
		mrs.Data = [][]interface{}{make([]interface{}, len(bat.Vecs))}
	}

	colSlices := &ColumnSlices{
		ctx:             execCtx.reqCtx,
		colIdx2SliceIdx: make([]int, len(bat.Vecs)),
		dataSet:         bat,
	}
	defer colSlices.Close()
	err := convertBatchToSlices(execCtx.reqCtx, execCtx.ses, bat, colSlices)
	if err != nil {
		return err
	}
	colSlices.safeRefSlice = !isShowTableStatus
	if isShowTableStatus {
		for j := 0; j < n; j++ { //row index
			err = extractRowFromEveryVector2(execCtx.reqCtx, execCtx.ses, bat, j, mrs.Data[0], !isShowTableStatus, colSlices)
			if err != nil {
				return err
			}
			row2 := make([]interface{}, len(mrs.Data[0]))
			copy(row2, mrs.Data[0])
			ses.AppendData(row2)
		}
	} else {
		if err = mp.writeResultSetRow2(&mrs, colSlices, uint64(n), crs); err != nil {
			execCtx.ses.Error(execCtx.reqCtx,
				"Flush error",
				zap.Error(err))
			return err
		}
	}
	return nil
}

func (mp *MysqlProtocolImpl) WriteHandshake() error {
	hsV10pkt, err := mp.makeHandshakeV10Payload()
	if err != nil {
		return err
	}
	return mp.writePackets(hsV10pkt)
}

func (mp *MysqlProtocolImpl) WriteOK(affectedRows, lastInsertId uint64, status, warnings uint16, message string) error {
	status = mp.responseStatus(status)
	return mp.sendOKPacket(affectedRows, lastInsertId, status, warnings, message)
}

func (mp *MysqlProtocolImpl) WriteOKtWithEOF(affectedRows, lastInsertId uint64, status, warnings uint16, message string) error {
	status = mp.responseStatus(status)
	return mp.sendOKPacketWithEof(affectedRows, lastInsertId, status, warnings, message)
}

func (mp *MysqlProtocolImpl) WriteEOF(warnings, status uint16) error {
	status = mp.responseStatus(status)
	return mp.sendEOFPacket(warnings, status)
}

func (mp *MysqlProtocolImpl) WriteEOFIF(warnings uint16, status uint16) error {
	return mp.SendEOFPacketIf(warnings, status)
}
func (mp *MysqlProtocolImpl) WriteEOFIFAndNoFlush(warnings uint16, status uint16) error {
	status = mp.responseStatus(status)
	if mp.capability&CLIENT_DEPRECATE_EOF == 0 {
		data := mp.makeEOFPayload(warnings, status)
		return mp.appendPacket(data)
	}
	return nil
}

func (mp *MysqlProtocolImpl) WriteEOFOrOK(warnings uint16, status uint16) error {
	status = mp.responseStatus(status)
	return mp.sendEOFOrOkPacket(warnings, status)
}

func (mp *MysqlProtocolImpl) WriteEOFOrOKWithAffectedRows(affectedRows uint64, warnings uint16, status uint16) error {
	status = mp.responseStatus(status)
	if mp.capability&CLIENT_DEPRECATE_EOF != 0 {
		return mp.sendOKPacketWithEof(affectedRows, 0, status, warnings, "")
	}
	return mp.sendEOFPacket(warnings, status)
}

func (mp *MysqlProtocolImpl) WriteERR(errorCode uint16, sqlState, errorMessage string) error {
	return mp.sendErrPacket(errorCode, sqlState, errorMessage)
}

func (mp *MysqlProtocolImpl) WriteLengthEncodedNumber(u uint64) error {
	return mp.SendColumnCountPacket(u)
}

func (mp *MysqlProtocolImpl) WriteColumnDef(ctx context.Context, column Column, i int) error {
	_, err := mp.SendColumnDefinitionPacket(ctx, column, i)
	return err
}

func (mp *MysqlProtocolImpl) WriteRow() error {
	//TODO implement me
	panic("implement me")
}

func (mp *MysqlProtocolImpl) WriteTextRow() error {
	//TODO implement me
	panic("implement me")
}

func (mp *MysqlProtocolImpl) WriteBinaryRow() error {
	//TODO implement me
	panic("implement me")
}

func (mp *MysqlProtocolImpl) WriteResponse(ctx context.Context, resp *Response) error {
	return mp.SendResponse(ctx, resp)
}

func (mp *MysqlProtocolImpl) WritePrepareResponse(ctx context.Context, stmt *PrepareStmt) error {
	return mp.SendPrepareResponse(ctx, stmt)
}

func (mp *MysqlProtocolImpl) Read() ([]byte, error) {
	return mp.tcpConn.Read()
}
func (mp *MysqlProtocolImpl) ReadLoadLocalPacket() ([]byte, error) {
	return mp.tcpConn.ReadLoadLocalPacket()
}
func (mp *MysqlProtocolImpl) FreeLoadLocal() {
	mp.tcpConn.FreeLoadLocal()
}

// InterruptLoadLocalIO, ClearLoadLocalIOInterrupt, LoadLocalFramingBroken and
// ReadLoadLocalPacketWithTimeout wire the LOAD DATA LOCAL drain contract
// through to the underlying connection. Without them the upload owner sees an
// opaque MysqlRrWr, falls back to the legacy Disconnect, and a finite client
// upload interrupted by cancellation or an ordinary statement error loses the
// connection with 2013 instead of receiving the statement error (#30640).
func (mp *MysqlProtocolImpl) InterruptLoadLocalIO() {
	mp.tcpConn.InterruptLoadLocalIO()
}

func (mp *MysqlProtocolImpl) ClearLoadLocalIOInterrupt() {
	mp.tcpConn.ClearLoadLocalIOInterrupt()
}

// LoadLocalFramingBroken reports an unfinished or invalid frame. Only the
// upload owner's discard can recover it from preserved progress.
func (mp *MysqlProtocolImpl) LoadLocalFramingBroken() bool {
	return mp.tcpConn.LoadLocalFramingBroken()
}

func (mp *MysqlProtocolImpl) ReadLoadLocalPacketWithTimeout(timeout time.Duration, deadline time.Time) ([]byte, error) {
	return mp.tcpConn.ReadLoadLocalPacketWithTimeout(timeout, deadline)
}
func (mp *MysqlProtocolImpl) DiscardLoadLocalPacket(timeout time.Duration, deadline time.Time, budget int64) (int64, bool, error) {
	return mp.tcpConn.DiscardLoadLocalPacket(timeout, deadline, budget)
}
func (mp *MysqlProtocolImpl) Free(buf []byte) {
	mp.tcpConn.allocator.Free(buf)
}

func (mp *MysqlProtocolImpl) GetSession() *Session {
	mp.m.Lock()
	defer mp.m.Unlock()
	return mp.ses
}

func (mp *MysqlProtocolImpl) GetCapability() uint32 {
	mp.m.Lock()
	defer mp.m.Unlock()
	return mp.capability
}

// HasBufferedReadData reports whether unread bytes remain in the protocol read buffer.
func (mp *MysqlProtocolImpl) HasBufferedReadData() bool {
	return mp != nil && mp.tcpConn != nil && mp.tcpConn.HasBufferedReadData()
}

// GetCollationID returns the negotiated client collation. The value is part
// of the immutable protocol shape of a cached backend connection.
func (mp *MysqlProtocolImpl) GetCollationID() int {
	mp.m.Lock()
	defer mp.m.Unlock()
	return mp.collationID
}

func (mp *MysqlProtocolImpl) SetCapability(cap uint32) {
	mp.m.Lock()
	defer mp.m.Unlock()
	mp.capability = cap
}

func (mp *MysqlProtocolImpl) AddSequenceId(a uint8) {
	mp.tcpConn.sequenceId += a
}

func (mp *MysqlProtocolImpl) SetSequenceID(value uint8) {
	mp.tcpConn.sequenceId = value
}

func (mp *MysqlProtocolImpl) GetDatabaseName() string {
	val := mp.database.Load()
	if val == nil {
		return ""
	}
	return val.(string)
}

func (mp *MysqlProtocolImpl) SetDatabaseName(s string) {
	mp.database.Store(s)
}

func (mp *MysqlProtocolImpl) GetAuthString() []byte {
	mp.m.Lock()
	defer mp.m.Unlock()
	return mp.authString
}

func (mp *MysqlProtocolImpl) GetAuthResponse() []byte {
	mp.m.Lock()
	defer mp.m.Unlock()
	return mp.authResponse
}

func (mp *MysqlProtocolImpl) GetUserName() string {
	val := mp.username.Load()
	if val == nil {
		return ""
	}
	return val.(string)
}

func (mp *MysqlProtocolImpl) SetUserName(s string) {
	mp.username.Store(s)
}

// CalculateOutTrafficBytes returns bytes accepted by the connection writer and
// completed MySQL protocol packets. It does not estimate TCP/TLS overhead.
func (mp *MysqlProtocolImpl) CalculateOutTrafficBytes(reset bool) (bytes int64, packets int64) {
	ses := mp.GetSession()
	if ses == nil {
		return 0, 0
	}
	bytes = int64(ses.GetOutputBytes())
	packets = ses.GetFlushPacketCnt()
	if reset {
		ses.ResetPacketCounter()
	}
	return
}

func (mp *MysqlProtocolImpl) ResetStatistics() {
	mp.resetStats()
}

// Reset implements the MysqlWriter interface.
func (mp *MysqlProtocolImpl) Reset(ses *Session) {
	mp.ResetStatistics()
	mp.SetSession(ses)
}

func (mp *MysqlProtocolImpl) GetConnectAttrs() map[string]string {
	mp.m.Lock()
	defer mp.m.Unlock()
	return mp.connectAttrs
}

func (mp *MysqlProtocolImpl) Close() {
	mp.m.Lock()
	defer mp.m.Unlock()
	mp.safeQuit()
	if mp.strconvBuffer != nil {
		mp.strconvBuffer = nil
	}
	if mp.lenEncBuffer != nil {
		mp.lenEncBuffer = nil
	}
	if mp.binaryNullBuffer != nil {
		mp.binaryNullBuffer = nil
	}
	mp.ses = nil
	mp.tcpConn.SetSession(nil)
}

func (mp *MysqlProtocolImpl) SetSession(ses *Session) {
	mp.m.Lock()
	defer mp.m.Unlock()
	mp.ses = ses
	mp.tcpConn.SetSession(ses)
}

// handshake response 41
type response41 struct {
	capabilities      uint32
	maxPacketSize     uint32
	collationID       uint8
	username          string
	authResponse      []byte
	database          string
	clientPluginName  string
	isAskForTlsHeader bool
	connectAttrs      map[string]string
}

// handshake response 320
type response320 struct {
	capabilities      uint32
	maxPacketSize     uint32
	username          string
	authResponse      []byte
	database          string
	isAskForTlsHeader bool
}

// changeUserRequest is the command-phase authentication payload described by
// COM_CHANGE_USER. It is intentionally parsed from the negotiated capability
// mask rather than accepting a handshake-response packet: the two layouts are
// similar, but not interchangeable.
type changeUserRequest struct {
	username         string
	authResponse     []byte
	database         string
	collationID      int
	hasCollation     bool
	clientPluginName string
	connectAttrs     map[string]string
}

type mysqlProtocolSessionState struct {
	session       *Session
	username      string
	database      string
	authResponse  []byte
	authString    []byte
	collationID   int
	collationName string
	charset       string
	connectAttrs  map[string]string
}

func (mp *MysqlProtocolImpl) snapshotSessionState() mysqlProtocolSessionState {
	mp.m.Lock()
	defer mp.m.Unlock()
	return mysqlProtocolSessionState{
		session:       mp.ses,
		username:      mp.GetUserName(),
		database:      mp.GetDatabaseName(),
		authResponse:  append([]byte(nil), mp.authResponse...),
		authString:    append([]byte(nil), mp.authString...),
		collationID:   mp.collationID,
		collationName: mp.collationName,
		charset:       mp.charset,
		connectAttrs:  maps.Clone(mp.connectAttrs),
	}
}

func (mp *MysqlProtocolImpl) setSessionState(state mysqlProtocolSessionState) {
	mp.m.Lock()
	defer mp.m.Unlock()
	mp.ses = state.session
	if mp.tcpConn != nil {
		mp.tcpConn.SetSession(state.session)
	}
	mp.username.Store(state.username)
	mp.database.Store(state.database)
	mp.authResponse = append(mp.authResponse[:0], state.authResponse...)
	mp.authString = append(mp.authString[:0], state.authString...)
	mp.collationID = state.collationID
	mp.collationName = state.collationName
	mp.charset = state.charset
	mp.connectAttrs = maps.Clone(state.connectAttrs)
}

func (mp *MysqlProtocolImpl) setChangeUserState(ses *Session, req changeUserRequest) {
	state := mysqlProtocolSessionState{
		session:      ses,
		username:     req.username,
		database:     req.database,
		authResponse: req.authResponse,
		connectAttrs: req.connectAttrs,
	}
	if req.hasCollation {
		collation, _ := lookupSupportedProtocolCollation(req.collationID)
		state.collationID = req.collationID
		state.collationName = collation.collationName
		state.charset = collation.charset
	} else {
		current := mp.snapshotSessionState()
		state.collationID = current.collationID
		state.collationName = current.collationName
		state.charset = current.charset
	}
	mp.setSessionState(state)
}

func (mp *MysqlProtocolImpl) parseChangeUserRequest(ctx context.Context, data []byte) (changeUserRequest, error) {
	var req changeUserRequest
	pos := 0
	var ok bool
	req.username, pos, ok = mp.readStringNUL(data, pos)
	if !ok {
		return req, moerr.NewInvalidInput(ctx, "malformed COM_CHANGE_USER username")
	}

	capability := mp.GetCapability()
	if capability&CLIENT_SECURE_CONNECTION != 0 {
		var authLength uint8
		authLength, pos, ok = mp.io.ReadUint8(data, pos)
		if !ok {
			return req, moerr.NewInvalidInput(ctx, "malformed COM_CHANGE_USER auth-response length")
		}
		req.authResponse, pos, ok = mp.readCountOfBytes(data, pos, int(authLength))
		if !ok {
			return req, moerr.NewInvalidInput(ctx, "malformed COM_CHANGE_USER auth-response")
		}
	} else {
		var auth string
		auth, pos, ok = mp.readStringNUL(data, pos)
		if !ok {
			return req, moerr.NewInvalidInput(ctx, "malformed COM_CHANGE_USER auth-response")
		}
		req.authResponse = []byte(auth)
	}

	req.database, pos, ok = mp.readStringNUL(data, pos)
	if !ok {
		return req, moerr.NewInvalidInput(ctx, "malformed COM_CHANGE_USER database")
	}
	if pos < len(data) && capability&CLIENT_PROTOCOL_41 != 0 {
		var collationID uint16
		collationID, pos, ok = mp.io.ReadUint16(data, pos)
		if !ok {
			return req, moerr.NewInvalidInput(ctx, "malformed COM_CHANGE_USER character set")
		}
		req.collationID = int(collationID)
		if _, exists := lookupSupportedProtocolCollation(req.collationID); !exists {
			return req, moerr.NewInvalidInputf(ctx, "unsupported COM_CHANGE_USER character set %d", collationID)
		}
		req.hasCollation = true
	}
	if pos < len(data) && capability&CLIENT_PLUGIN_AUTH != 0 {
		req.clientPluginName, pos, ok = mp.readStringNUL(data, pos)
		if !ok {
			return req, moerr.NewInvalidInput(ctx, "malformed COM_CHANGE_USER authentication plugin")
		}
	}
	if pos < len(data) && capability&CLIENT_CONNECT_ATTRS != 0 {
		var attrsLength uint64
		attrsLength, pos, ok = mp.readIntLenEnc(data, pos)
		if !ok || attrsLength > uint64(len(data)-pos) {
			return req, moerr.NewInvalidInput(ctx, "malformed COM_CHANGE_USER connection attributes length")
		}
		end := pos + int(attrsLength)
		req.connectAttrs = make(map[string]string)
		for pos < end {
			var key, value string
			key, pos, ok = mp.readStringLenEnc(data[:end], pos)
			if !ok {
				return req, moerr.NewInvalidInput(ctx, "malformed COM_CHANGE_USER connection attribute key")
			}
			value, pos, ok = mp.readStringLenEnc(data[:end], pos)
			if !ok {
				return req, moerr.NewInvalidInput(ctx, "malformed COM_CHANGE_USER connection attribute value")
			}
			req.connectAttrs[key] = value
		}
	}
	if pos != len(data) {
		return req, moerr.NewInvalidInput(ctx, "malformed COM_CHANGE_USER trailing data")
	}
	req.authResponse = append([]byte(nil), req.authResponse...)
	return req, nil
}

func (mp *MysqlProtocolImpl) SendPrepareResponse(ctx context.Context, stmt *PrepareStmt) error {
	dcPrepare, ok := stmt.PreparePlan.GetDcl().Control.(*planPb.DataControl_Prepare)
	if !ok {
		return moerr.NewInternalError(ctx, "can not get Prepare plan in prepareStmt")
	}
	stmtID, err := GetPrepareStmtID(ctx, stmt.Name)
	if err != nil {
		return moerr.NewInternalError(ctx, "can not get Prepare stmtID")
	}
	paramTypes := dcPrepare.Prepare.ParamTypes
	numParams := len(paramTypes)
	ses := mp.GetSession()
	columns := getPreparedResultColumns(stmt, sessionTxnHaveDDL(ses))
	directIntegerLengths := directIntegerResultLengths(stmt.PrepareStmt, columns)
	numColumns := len(columns)
	switch stmt.PrepareStmt.(type) {
	case *tree.ShowColumns, *tree.ShowCollation:
		stmt.ColDefData, err = makeStatementColumnDefData(ctx, mp, stmt.PrepareStmt, columns)
		if err != nil {
			return err
		}
	}

	var data []byte
	// status ok
	data = append(data, 0)
	// stmt id
	data = mp.io.AppendUint32(data, uint32(stmtID))
	// number columns
	data = mp.io.AppendUint16(data, uint16(numColumns))
	// number params
	data = mp.io.AppendUint16(data, uint16(numParams))
	// filter [00]
	data = append(data, 0)
	// warning count
	data = mp.io.AppendUint16(data, ses.warningCount())
	if err := mp.appendPacket(data); err != nil {
		return err
	}

	cmd := int(COM_STMT_PREPARE)
	for i := 0; i < numParams; i++ {
		column := new(MysqlColumn)
		column.SetName("?")

		err = convertEngineTypeToMysqlType(ctx, types.T(paramTypes[i]), column)
		if err != nil {
			return err
		}
		setCharacter(column)

		_, err = mp.SendColumnDefinitionPacket(ctx, column, cmd)
		if err != nil {
			return err
		}
	}
	if numParams > 0 {
		if err := mp.SendEOFPacketIf(0, mp.GetSession().GetTxnHandler().GetServerStatus()); err != nil {
			return err
		}
	}
	if stmt.ColDefData == nil || len(stmt.ColDefData) != numColumns {
		stmt.ColDefData = nil
		for i := 0; i < numColumns; i++ {
			column, err := colDef2MysqlColumn(ctx, columns[i])
			if err != nil {
				return err
			}
			applyDirectIntegerResultMetadata(column, directIntegerLengths, i)
			colDefPacket, err := mp.SendColumnDefinitionPacket(ctx, column, cmd)
			if err != nil {
				return err
			}
			stmt.ColDefData = append(stmt.ColDefData, colDefPacket)
		}
	} else {
		for i := 0; i < numColumns; i++ {
			err = mp.WriteColumnDefBytes(stmt.ColDefData[i])
			if err != nil {
				return err
			}
		}
	}

	if numColumns > 0 {
		if err := mp.SendEOFPacketIf(0, mp.GetSession().GetTxnHandler().GetServerStatus()); err != nil {
			return err
		}
	}

	return mp.flush()
}

func (mp *MysqlProtocolImpl) ParseSendLongData(ctx context.Context, proc *process.Process, stmt *PrepareStmt, data []byte, pos int) error {
	stmt.proc = proc
	dcPrepare, ok := stmt.PreparePlan.GetDcl().Control.(*planPb.DataControl_Prepare)
	if !ok {
		return moerr.NewInternalError(ctx, "can not get Prepare plan in prepareStmt")
	}
	numParams := len(dcPrepare.Prepare.ParamTypes)

	paramIdx, newPos, ok := mp.io.ReadUint16(data, pos)
	if !ok {
		return moerr.NewInvalidInput(ctx, "mysql protocol error, malformed packet")
	}
	pos = newPos
	if int(paramIdx) >= numParams {
		return moerr.NewInternalErrorf(ctx, "get param index out of range. get %d, param length is %d", paramIdx, numParams)
	}

	length := len(data) - pos
	val, _, ok := mp.readCountOfBytes(data, pos, length)
	if !ok {
		return moerr.NewInvalidInput(ctx, "mysql protocol error, malformed packet")
	}
	allowed, err := mp.GetSession().GetSessionSysVar("max_allowed_packet")
	if err != nil {
		return err
	}
	limit, ok := allowed.(int64)
	if !ok {
		return moerr.NewInternalErrorf(ctx, "invalid max_allowed_packet value %T", allowed)
	}
	return stmt.appendLongData(ctx, proc, int(paramIdx), val, limit)
}

func (mp *MysqlProtocolImpl) ParseExecuteData(ctx context.Context, proc *process.Process, stmt *PrepareStmt, data []byte, pos int) error {
	var err error
	// The fixed part after the statement id contains the cursor flag and the
	// four-byte iteration count. Check it before changing statement state; a
	// zero-parameter EXECUTE has no later reads to catch a truncated count.
	if pos < 0 || pos > len(data) || len(data)-pos < 5 {
		return moerr.NewInvalidInput(ctx, "mysql protocol error, malformed packet")
	}
	stmt.proc = proc
	if stmt.longDataErr != nil {
		return stmt.longDataErr
	}
	dcPrepare, ok := stmt.PreparePlan.GetDcl().Control.(*planPb.DataControl_Prepare)
	if !ok {
		return moerr.NewInternalError(ctx, "can not get Prepare plan in prepareStmt")
	}
	numParams := len(dcPrepare.Prepare.ParamTypes)

	if stmt.params != nil && stmt.paramsMP != proc.Mp() {
		// The parameter vector is rewritten through this execution's pool.
		if stmt.proc.GetPrepareParams() == stmt.params {
			stmt.proc.SetPrepareParams(nil)
		}
		stmt.params.Free(stmt.paramsMP)
		stmt.params, stmt.paramsMP = nil, nil
	}
	if stmt.params == nil {
		stmt.params = vector.NewVec(types.T_text.ToType(), proc.Mp())
		stmt.paramsMP = proc.Mp()
		for i := 0; i < numParams; i++ {
			err = vector.AppendBytes(stmt.params, []byte{}, false, proc.Mp())
			if err != nil {
				return err
			}
		}
	}

	var flag uint8
	flag, pos, ok = mp.io.ReadUint8(data, pos)
	if !ok {
		return moerr.NewInternalError(ctx, "malform packet")

	}
	switch flag {
	case 0: // CURSOR_TYPE_NO_CURSOR
		stmt.cursorRequested = false
	case 1: // CURSOR_TYPE_READ_ONLY
		stmt.cursorRequested = true
	default:
		stmt.cursorRequested = false
		return moerr.NewInvalidInputf(ctx, "unsupported Prepare flag '%v'", flag)
	}

	// skip iteration-count, always 1
	pos += 4

	if numParams > 0 {
		paramTypes := stmt.ParamTypes
		newParamTypes := false
		var nullBitmaps []byte
		nullBitmapLen := (numParams + 7) >> 3
		nullBitmaps, pos, ok = mp.readCountOfBytes(data, pos, nullBitmapLen)
		if !ok {
			return moerr.NewInvalidInput(ctx, "mysql protocol error, malformed packet")
		}

		// new param bound flag
		var newParamBoundFlag uint8
		newParamBoundFlag, pos, ok = mp.io.ReadUint8(data, pos)
		if !ok {
			return moerr.NewInvalidInput(ctx, "mysql protocol error, malformed packet")
		}
		if newParamBoundFlag != 0 {
			// MySQL treats every nonzero flag as a new type vector. Decode into
			// local state first so a malformed packet cannot discard the types
			// saved by the previous successful EXECUTE.
			paramTypes, pos, ok = mp.readCountOfBytes(data, pos, numParams<<1)
			if !ok {
				return moerr.NewInvalidInput(ctx, "mysql protocol error, malformed packet")
			}
			newParamTypes = true
		}

		// Every position is rewritten below (long data, NULL or a value), so
		// this execution starts from an empty area that keeps its capacity: the
		// statement's parameter storage grows only when this execution's strings
		// need more room than any earlier one, and is otherwise reused.
		stmt.params.CleanOnlyData()
		stmt.params.SetLength(numParams)
		// A NULL only sets its bit: clear every row so none keeps an earlier
		// execution's value, which may point past the emptied area.
		clear(vector.MustFixedColNoTypeCheck[types.Varlena](stmt.params))

		// get paramters and set value to session variables
		for i := 0; i < numParams; i++ {
			// Materialize each streamed parameter only once. Long data takes
			// precedence over the execute NULL bitmap, including an empty chunk.
			// ref https://dev.mysql.com/doc/internals/en/com-stmt-send-long-data.html
			if _, ok := stmt.getFromSendLongData[i]; ok {
				value := stmt.longDataBuffers[i]
				if len(value) > types.VarlenaInlineSize &&
					int64(len(stmt.params.GetArea()))+int64(len(value)) > mpool.MaxAllocationSize() {
					return moerr.NewInvalidInput(ctx, "prepared parameter vector area exceeds allocation limit")
				}
				if err = vector.SetBytesAt(stmt.params, i, value, proc.Mp()); err != nil {
					return err
				}
				stmt.params.GetNulls().Unset(uint64(i))
				stmt.releaseLongDataBuffer(i)
				continue
			}

			if nullBitmaps[i>>3]&(1<<(uint(i)%8)) > 0 {
				err = util.SetAnyToStringVector(proc, nil, stmt.params, i)
				if err != nil {
					return err
				}
				continue
			}

			if (i<<1)+1 >= len(paramTypes) {
				return moerr.NewInvalidInput(ctx, "mysql protocol error, malformed packet")

			}
			tp := paramTypes[i<<1]
			isUnsigned := (paramTypes[(i<<1)+1] & 0x80) > 0

			switch defines.MysqlType(tp) {
			case defines.MYSQL_TYPE_NULL:
				err = util.SetAnyToStringVector(proc, nil, stmt.params, i)

			case defines.MYSQL_TYPE_BIT:
				val, newPos, ok := mp.io.ReadUint64(data, pos)
				if !ok {
					return moerr.NewInvalidInput(ctx, "mysql protocol error, malformed packet")
				}

				pos = newPos
				err = util.SetAnyToStringVector(proc, val, stmt.params, i)

			case defines.MYSQL_TYPE_TINY:
				val, newPos, ok := mp.io.ReadUint8(data, pos)
				if !ok {
					return moerr.NewInvalidInput(ctx, "mysql protocol error, malformed packet")

				}

				pos = newPos
				if isUnsigned {
					// vars[i] = val
					err = util.SetAnyToStringVector(proc, val, stmt.params, i)
				} else {
					// vars[i] = int8(val)
					err = util.SetAnyToStringVector(proc, int8(val), stmt.params, i)
				}

			case defines.MYSQL_TYPE_SHORT, defines.MYSQL_TYPE_YEAR:
				val, newPos, ok := mp.io.ReadUint16(data, pos)
				if !ok {
					return moerr.NewInvalidInput(ctx, "mysql protocol error, malformed packet")
				}

				pos = newPos
				if isUnsigned {
					err = util.SetAnyToStringVector(proc, val, stmt.params, i)
				} else {
					err = util.SetAnyToStringVector(proc, int16(val), stmt.params, i)
				}

			case defines.MYSQL_TYPE_INT24, defines.MYSQL_TYPE_LONG:
				val, newPos, ok := mp.io.ReadUint32(data, pos)
				if !ok {
					return moerr.NewInvalidInput(ctx, "mysql protocol error, malformed packet")
				}

				pos = newPos
				if isUnsigned {
					err = util.SetAnyToStringVector(proc, val, stmt.params, i)
				} else {
					err = util.SetAnyToStringVector(proc, int32(val), stmt.params, i)
				}

			case defines.MYSQL_TYPE_LONGLONG:
				val, newPos, ok := mp.io.ReadUint64(data, pos)
				if !ok {
					return moerr.NewInvalidInput(ctx, "mysql protocol error, malformed packet")
				}

				pos = newPos
				if isUnsigned {
					err = util.SetAnyToStringVector(proc, val, stmt.params, i)
				} else {
					err = util.SetAnyToStringVector(proc, int64(val), stmt.params, i)
				}

			case defines.MYSQL_TYPE_FLOAT:
				val, newPos, ok := mp.io.ReadUint32(data, pos)
				if !ok {
					return moerr.NewInvalidInput(ctx, "mysql protocol error, malformed packet")

				}
				pos = newPos
				err = util.SetAnyToStringVector(proc, math.Float32frombits(val), stmt.params, i)

			case defines.MYSQL_TYPE_DOUBLE:
				val, newPos, ok := mp.io.ReadUint64(data, pos)
				if !ok {
					return moerr.NewInvalidInput(ctx, "mysql protocol error, malformed packet")
				}
				pos = newPos
				err = util.SetAnyToStringVector(proc, math.Float64frombits(val), stmt.params, i)

			// Binary/varbinary has mysql_type_varchar.
			case defines.MYSQL_TYPE_VARCHAR, defines.MYSQL_TYPE_VAR_STRING, defines.MYSQL_TYPE_STRING, defines.MYSQL_TYPE_DECIMAL,
				defines.MYSQL_TYPE_ENUM, defines.MYSQL_TYPE_SET, defines.MYSQL_TYPE_GEOMETRY, defines.MYSQL_TYPE_UUID:
				val, newPos, ok := mp.readStringLenEnc(data, pos)
				if !ok {
					return moerr.NewInvalidInput(ctx, "mysql protocol error, malformed packet")
				}
				pos = newPos
				err = util.SetAnyToStringVector(proc, val, stmt.params, i)

			case defines.MYSQL_TYPE_BLOB, defines.MYSQL_TYPE_TINY_BLOB, defines.MYSQL_TYPE_MEDIUM_BLOB, defines.MYSQL_TYPE_LONG_BLOB, defines.MYSQL_TYPE_TEXT, defines.MYSQL_TYPE_JSON:
				val, newPos, ok := mp.readStringLenEnc(data, pos)
				if !ok {
					return moerr.NewInvalidInput(ctx, "mysql protocol error, malformed packet")
				}
				pos = newPos
				// vars[i] = []byte(val)
				err = util.SetAnyToStringVector(proc, val, stmt.params, i)

			case defines.MYSQL_TYPE_TIME:
				// See https://dev.mysql.com/doc/dev/mysql-server/latest/page_protocol_binary_resultset.html
				// for more details.
				length, newPos, ok := mp.io.ReadUint8(data, pos)
				if !ok {
					return moerr.NewInvalidInput(ctx, "mysql protocol error, malformed packet")
				}
				pos = newPos
				// The readers below index `data` at fixed offsets; make sure the
				// declared payload is actually present so a truncated packet returns
				// an error instead of panicking on an out-of-range slice.
				if pos+int(length) > len(data) {
					return moerr.NewInvalidInput(ctx, "mysql protocol error, malformed packet")
				}
				var val string
				switch length {
				case 0:
					val = "00:00:00"
				case 8, 12:
					pos, val, ok = mp.readTime(data, pos, length)
					if !ok {
						return moerr.NewInvalidInput(ctx, "mysql protocol error, malformed packet")
					}
				default:
					return moerr.NewInvalidInput(ctx, "mysql protocol error, malformed packet")
				}
				err = util.SetAnyToStringVector(proc, val, stmt.params, i)

			case defines.MYSQL_TYPE_DATE, defines.MYSQL_TYPE_DATETIME, defines.MYSQL_TYPE_TIMESTAMP:
				// See https://dev.mysql.com/doc/dev/mysql-server/latest/page_protocol_binary_resultset.html
				// for more details.
				length, newPos, ok := mp.io.ReadUint8(data, pos)
				if !ok {
					return moerr.NewInvalidInput(ctx, "mysql protocol error, malformed packet")

				}
				pos = newPos
				// The readers below index `data` at fixed offsets; make sure the
				// declared payload is actually present so a truncated packet returns
				// an error instead of panicking on an out-of-range slice.
				if pos+int(length) > len(data) {
					return moerr.NewInvalidInput(ctx, "mysql protocol error, malformed packet")
				}
				var val string
				switch length {
				case 0:
					val = "0000-00-00 00:00:00"
				case 4:
					pos, val = mp.readDate(data, pos)
				case 7:
					pos, val = mp.readDateTime(data, pos)
				case 11:
					pos, val = mp.readTimestamp(data, pos)
				default:
					return moerr.NewInvalidInput(ctx, "mysql protocol error, malformed packet")

				}
				err = util.SetAnyToStringVector(proc, val, stmt.params, i)

			case defines.MYSQL_TYPE_NEWDECIMAL:
				// use string for decimal.  Not tested
				val, newPos, ok := mp.readStringLenEnc(data, pos)
				if !ok {
					return moerr.NewInvalidInput(ctx, "mysql protocol error, malformed packet")

				}
				pos = newPos
				err = util.SetAnyToStringVector(proc, val, stmt.params, i)

			default:
				return moerr.NewInternalError(ctx, "unsupport parameter type")

			}

			if err != nil {
				return err
			}
		}
		if newParamTypes {
			stmt.ParamTypes = bytes.Clone(paramTypes)
		}
	}

	return nil
}

func (mp *MysqlProtocolImpl) readDate(data []byte, pos int) (int, string) {
	year, pos, _ := mp.io.ReadUint16(data, pos)
	month := data[pos]
	pos++
	day := data[pos]
	pos++
	return pos, fmt.Sprintf("%04d-%02d-%02d", year, month, day)
}

func (mp *MysqlProtocolImpl) readTime(data []byte, pos int, length uint8) (int, string, bool) {
	var retStr string
	if pos >= len(data) {
		return 0, "", false
	}
	negate := data[pos]
	pos++
	if negate == 1 {
		retStr += "-"
	}
	day, tmpPos, ok := mp.io.ReadUint32(data, pos)
	if !ok {
		return 0, "", false
	}
	pos = tmpPos
	if pos+3 > len(data) { //nolint:typecheck
		return 0, "", false
	}
	hour := uint64(day)*24 + uint64(data[pos])
	pos++
	minute := data[pos]
	pos++
	second := data[pos]
	pos++

	if length == 12 {
		var ms uint32
		ms, tmpPos, ok = mp.io.ReadUint32(data, pos)
		if !ok {
			return 0, "", false
		}
		pos = tmpPos
		retStr += fmt.Sprintf("%02d:%02d:%02d.%06d", hour, minute, second, ms)
	} else {
		retStr += fmt.Sprintf("%02d:%02d:%02d", hour, minute, second)
	}

	return pos, retStr, true
}

func (mp *MysqlProtocolImpl) readDateTime(data []byte, pos int) (int, string) {
	pos, date := mp.readDate(data, pos)
	hour := data[pos]
	pos++
	minute := data[pos]
	pos++
	second := data[pos]
	pos++
	return pos, fmt.Sprintf("%s %02d:%02d:%02d", date, hour, minute, second)
}

func (mp *MysqlProtocolImpl) readTimestamp(data []byte, pos int) (int, string) {
	pos, dateTime := mp.readDateTime(data, pos)
	microSecond, pos, _ := mp.io.ReadUint32(data, pos)
	return pos, fmt.Sprintf("%s.%06d", dateTime, microSecond)
}

// read an int with length encoded from the buffer at the position
// return the int ; position + the count of bytes for length encoded (1 or 3 or 4 or 9)
func (mp *MysqlProtocolImpl) readIntLenEnc(data []byte, pos int) (uint64, int, bool) {
	if pos >= len(data) {
		return 0, 0, false
	}
	switch data[pos] {
	case 0xfb:
		//zero, one byte
		return 0, pos + 1, true
	case 0xfc:
		// int in two bytes
		if pos+2 >= len(data) {
			return 0, 0, false
		}
		value := uint64(data[pos+1]) |
			uint64(data[pos+2])<<8
		return value, pos + 3, true
	case 0xfd:
		// int in three bytes
		if pos+3 >= len(data) {
			return 0, 0, false
		}
		value := uint64(data[pos+1]) |
			uint64(data[pos+2])<<8 |
			uint64(data[pos+3])<<16
		return value, pos + 4, true
	case 0xfe:
		// int in eight bytes
		if pos+8 >= len(data) {
			return 0, 0, false
		}
		value := uint64(data[pos+1]) |
			uint64(data[pos+2])<<8 |
			uint64(data[pos+3])<<16 |
			uint64(data[pos+4])<<24 |
			uint64(data[pos+5])<<32 |
			uint64(data[pos+6])<<40 |
			uint64(data[pos+7])<<48 |
			uint64(data[pos+8])<<56
		return value, pos + 9, true
	}
	// 0-250
	return uint64(data[pos]), pos + 1, true
}

func (mp *MysqlProtocolImpl) ReadIntLenEnc(data []byte, pos int) (uint64, int, bool) {
	return mp.readIntLenEnc(data, pos)
}

// write an int with length encoded into the buffer at the position
// return position + the count of bytes for length encoded (1 or 3 or 4 or 9)
func (mp *MysqlProtocolImpl) writeIntLenEnc(data []byte, pos int, value uint64) int {
	switch {
	case value < 251:
		data[pos] = byte(value)
		return pos + 1
	case value < (1 << 16):
		data[pos] = 0xfc
		data[pos+1] = byte(value)
		data[pos+2] = byte(value >> 8)
		return pos + 3
	case value < (1 << 24):
		data[pos] = 0xfd
		data[pos+1] = byte(value)
		data[pos+2] = byte(value >> 8)
		data[pos+3] = byte(value >> 16)
		return pos + 4
	default:
		data[pos] = 0xfe
		data[pos+1] = byte(value)
		data[pos+2] = byte(value >> 8)
		data[pos+3] = byte(value >> 16)
		data[pos+4] = byte(value >> 24)
		data[pos+5] = byte(value >> 32)
		data[pos+6] = byte(value >> 40)
		data[pos+7] = byte(value >> 48)
		data[pos+8] = byte(value >> 56)
		return pos + 9
	}
}

// append an int with length encoded to the buffer
// return the buffer
func (mp *MysqlProtocolImpl) appendIntLenEnc(value uint64) error {
	mp.lenEncBuffer = mp.lenEncBuffer[:9]
	pos := mp.writeIntLenEnc(mp.lenEncBuffer, 0, value)
	err := mp.append(mp.lenEncBuffer[:pos]...)
	if err != nil {
		return err
	}
	return nil
}

// read the count of bytes from the buffer at the position
// return bytes slice ; position + count ; true - succeeded or false - failed
func (mp *MysqlProtocolImpl) readCountOfBytes(data []byte, pos int, count int) ([]byte, int, bool) {
	// count may come from a client-supplied length-encoded integer; reject
	// negative values (uint64 > MaxInt64 converted to int) before slicing.
	if count < 0 || pos < 0 || pos > len(data) || count > len(data)-pos {
		return nil, 0, false
	}
	return data[pos : pos+count], pos + count, true
}

// write the count of bytes into the buffer at the position
// return position + the number of bytes
func (mp *MysqlProtocolImpl) writeCountOfBytes(data []byte, pos int, value []byte) int {
	pos += copy(data[pos:], value)
	return pos
}

// append the count of bytes to the buffer
// return the buffer
func (mp *MysqlProtocolImpl) appendCountOfBytes(value []byte) error {
	err := mp.append(value...)
	if err != nil {
		return err
	}
	return nil
}

// read a string with fixed length from the buffer at the position
// return string ; position + length ; true - succeeded or false - failed
func (mp *MysqlProtocolImpl) readStringFix(data []byte, pos int, length int) (string, int, bool) {
	var sdata []byte
	var ok bool
	sdata, pos, ok = mp.readCountOfBytes(data, pos, length)
	if !ok {
		return "", 0, false
	}
	return string(sdata), pos, true
}

// write a string with fixed length into the buffer at the position
// return pos + string.length
func (mp *MysqlProtocolImpl) writeStringFix(data []byte, pos int, value string, length int) int {
	pos += copy(data[pos:], value[0:length])
	return pos
}

// append a string with fixed length to the buffer
// return the buffer
func (mp *MysqlProtocolImpl) appendStringFix(value string, length int) error {
	err := mp.append(commonutil.UnsafeStringToBytes(value[:length])...)
	if err != nil {
		return err
	}
	return nil
}

// read a string appended with zero from the buffer at the position
// return string ; position + length of the string + 1; true - succeeded or false - failed
func (mp *MysqlProtocolImpl) readStringNUL(data []byte, pos int) (string, int, bool) {
	zeroPos := bytes.IndexByte(data[pos:], 0)
	if zeroPos == -1 {
		return "", 0, false
	}
	return string(data[pos : pos+zeroPos]), pos + zeroPos + 1, true
}

// write a string into the buffer at the position, then appended with 0
// return pos + string.length + 1
func (mp *MysqlProtocolImpl) writeStringNUL(data []byte, pos int, value string) int {
	pos = mp.writeStringFix(data, pos, value, len(value))
	data[pos] = 0
	return pos + 1
}

// read a string with length encoded from the buffer at the position
// return string ; position + the count of bytes for length encoded (1 or 3 or 4 or 9) + length of the string; true - succeeded or false - failed
func (mp *MysqlProtocolImpl) readStringLenEnc(data []byte, pos int) (string, int, bool) {
	var value uint64
	var ok bool
	value, pos, ok = mp.readIntLenEnc(data, pos)
	if !ok {
		return "", 0, false
	}
	// Compare as uint64 before converting: a length above MaxInt64 would
	// become a negative int and pass a signed bounds check.
	if pos > len(data) || value > uint64(len(data)-pos) {
		return "", 0, false
	}
	sLength := int(value)
	return string(data[pos : pos+sLength]), pos + sLength, true
}

// write a string with length encoded into the buffer at the position
// return position + the count of bytes for length encoded (1 or 3 or 4 or 9) + length of the string;
func (mp *MysqlProtocolImpl) writeStringLenEnc(data []byte, pos int, value string) int {
	pos = mp.writeIntLenEnc(data, pos, uint64(len(value)))
	return mp.writeStringFix(data, pos, value, len(value))
}

var AppendStringLenEnc = func(mp *MysqlProtocolImpl, value string) error {
	return mp.appendStringLenEnc(value)
}

// append a string with length encoded to the buffer
// return the buffer
func (mp *MysqlProtocolImpl) appendStringLenEnc(value string) error {
	err := mp.appendIntLenEnc(uint64(len(value)))
	if err != nil {
		return err
	}
	err = mp.appendStringFix(value, len(value))
	if err != nil {
		return err
	}
	return nil
}

var AppendCountOfBytesLenEnc = func(mp *MysqlProtocolImpl, value []byte) error {
	return mp.appendCountOfBytesLenEnc(value)
}

// append bytes with length encoded to the buffer
// return the buffer
func (mp *MysqlProtocolImpl) appendCountOfBytesLenEnc(value []byte) error {
	err := mp.appendIntLenEnc(uint64(len(value)))
	if err != nil {
		return err
	}
	err = mp.appendCountOfBytes(value)
	if err != nil {
		return err
	}
	return nil
}

// appendDecimalLenEnc appends the text of a decimal cell, with zerofillDigits
// digits before the point if the column has ZEROFILL, with length encoded to
// the buffer.
func (mp *MysqlProtocolImpl) appendDecimalLenEnc(colSlices *ColumnSlices, r, i uint64, zerofillDigits int) error {
	text, err := AppendDecimal(mp.strconvBuffer[:0], colSlices, r, i)
	if err != nil {
		return err
	}
	mp.strconvBuffer = text
	if zerofillDigits > 0 {
		return AppendStringLenEnc(mp, padZerofillDecimalText(string(text), zerofillDigits))
	}
	return AppendCountOfBytesLenEnc(mp, text)
}

// append an int64 value converted to string with length encoded to the buffer
// return the buffer
func (mp *MysqlProtocolImpl) appendStringLenEncOfInt64(value int64) error {
	mp.strconvBuffer = mp.strconvBuffer[:0]
	mp.strconvBuffer = strconv.AppendInt(mp.strconvBuffer, value, 10)
	err := mp.appendCountOfBytesLenEnc(mp.strconvBuffer)
	if err != nil {
		return err
	}
	return nil
}

// append an uint64 value converted to string with length encoded to the buffer
// return the buffer
func (mp *MysqlProtocolImpl) appendStringLenEncOfUint64(value uint64) error {
	mp.strconvBuffer = mp.strconvBuffer[:0]
	mp.strconvBuffer = strconv.AppendUint(mp.strconvBuffer, value, 10)
	err := mp.appendCountOfBytesLenEnc(mp.strconvBuffer)
	if err != nil {
		return err
	}
	return nil
}

// append an float32 value converted to string with length encoded to the buffer
// return the buffer
func (mp *MysqlProtocolImpl) appendStringLenEncOfFloat64(value float64, bitSize int) error {
	mp.strconvBuffer = mp.strconvBuffer[:0]
	if !math.IsInf(value, 0) {
		mp.strconvBuffer = strconv.AppendFloat(mp.strconvBuffer, value, 'f', -1, bitSize)
	} else {
		if math.IsInf(value, 1) {
			mp.strconvBuffer = append(mp.strconvBuffer, []byte("+Infinity")...)
		} else {
			mp.strconvBuffer = append(mp.strconvBuffer, []byte("-Infinity")...)
		}
	}
	err := mp.appendCountOfBytesLenEnc(mp.strconvBuffer)
	if err != nil {
		return err
	}
	return nil
}

func (mp *MysqlProtocolImpl) appendUint8(e uint8) error {
	err := mp.append(e)
	if err != nil {
		return err
	}
	return nil
}

func (mp *MysqlProtocolImpl) appendUint16(e uint16) error {
	buf := mp.lenEncBuffer[:2]
	pos := mp.io.WriteUint16(buf, 0, e)
	err := mp.append(buf[:pos]...)
	if err != nil {
		return err
	}
	return nil
}

func (mp *MysqlProtocolImpl) appendUint32(e uint32) error {
	buf := mp.lenEncBuffer[:4]
	pos := mp.io.WriteUint32(buf, 0, e)
	err := mp.append(buf[:pos]...)
	if err != nil {
		return err
	}
	return nil
}

func (mp *MysqlProtocolImpl) appendUint64(e uint64) error {
	buf := mp.lenEncBuffer[:8]
	pos := mp.io.WriteUint64(buf, 0, e)
	err := mp.append(buf[:pos]...)
	if err != nil {
		return err
	}
	return nil
}

// write the count of zeros into the buffer at the position
// return pos + count
func (mp *MysqlProtocolImpl) writeZeros(data []byte, pos int, count int) int {
	for i := 0; i < count; i++ {
		data[pos+i] = 0
	}
	return pos + count
}

// CheckPassword checks the authentication from password.
// the server get the auth string from HandShakeResponse
// pwd is SHA1(SHA1(password)), AUTH is from client
// hash1 = AUTH XOR SHA1( slat + pwd)
// hash2 = SHA1(hash1)
// check(hash2, hpwd)
func CheckPassword(pwd, salt, auth []byte) bool {
	sha := sha1.New()
	_, err := sha.Write(salt)
	if err != nil {
		return false
	}
	_, err = sha.Write(pwd)
	if err != nil {
		return false
	}
	hash1 := sha.Sum(nil)

	if len(auth) != len(hash1) {
		return false
	}

	for i := range hash1 {
		hash1[i] ^= auth[i]
	}

	hash2 := HashSha1(hash1)
	return bytes.Equal(pwd, hash2)
}

// applyNegotiatedSessionCharsetTo publishes the charset/collation selected by
// the MySQL protocol handshake into a newly initialized session. The handshake
// identity is already validated by HandleHandshake; validating the pair again
// keeps this boundary atomic if a protocol state is constructed by another
// path (for example COM_CHANGE_USER or COM_RESET_CONNECTION).
func (mp *MysqlProtocolImpl) applyNegotiatedSessionCharsetTo(ctx context.Context, ses *Session) error {
	if mp.collationName == "" || mp.charset == "" {
		return nil
	}
	if err := validateCharsetCollationPair(mp.charset, mp.collationName); err != nil {
		return err
	}
	if ses == nil {
		return moerr.NewInternalError(ctx, "cannot initialize negotiated charset without a session")
	}
	for _, name := range []string{
		"character_set_client",
		"character_set_connection",
		"character_set_results",
	} {
		if err := ses.SetSessionSysVar(ctx, name, mp.charset); err != nil {
			return err
		}
	}
	return ses.SetSessionSysVar(ctx, "collation_connection", mp.collationName)
}

func (mp *MysqlProtocolImpl) applyNegotiatedSessionCharset(ctx context.Context) error {
	return mp.applyNegotiatedSessionCharsetTo(ctx, mp.GetSession())
}

// the server authenticate that the client can connect and use the database
func (mp *MysqlProtocolImpl) authenticateUser(ctx context.Context, authResponse []byte) error {
	var psw []byte
	var err error
	var tenant *TenantInfo

	ses := mp.GetSession()
	if !mp.SV.SkipCheckUser {
		ses.Debugf(ctx, "authenticate user 1")
		psw, err = ses.AuthenticateUser(ctx, mp.GetUserName(), mp.GetDatabaseName(), mp.authResponse, mp.GetSalt(), CheckPassword)
		if err != nil {
			return err
		}

		// update the authString field. It will be sent to proxy to help it do authentication.
		mp.authString = psw

		ses.Debugf(ctx, "authenticate user 2")

		//TO Check password
		if CheckPassword(psw, mp.GetSalt(), authResponse) {
			ses.Debugf(ctx, "check password succeeded")
			// AuthenticateUser has finished its catalog transaction. Repair
			// accounts missed by a rolling upgrade's finite account snapshot
			// before allowing queries on this CN. Bootstrap special users have
			// no catalog create_version and must not enter the upgrade path.
			if createVersion := ses.GetCreateVersion(); createVersion != "" {
				if err = ses.MaybeUpgradeTenant(ctx, createVersion, int64(ses.GetTenantInfo().GetTenantID())); err != nil {
					return err
				}
			}
			bh := ses.GetBackgroundExec(ctx)
			defer bh.Close()
			if err = ses.InitSystemVariables(ctx, bh); err != nil {
				return err
			}
		} else {
			return moerr.NewInternalError(ctx, "check password failed")
		}
	} else {
		ses.Debugf(ctx, "skip authenticate user")
		//Get tenant info
		tenant, err = GetTenantInfo(ctx, mp.GetUserName())
		if err != nil {
			return err
		}

		if ses != nil {
			ses.SetTenantInfo(tenant)

			//TO Check password
			if len(psw) == 0 || CheckPassword(psw, mp.GetSalt(), authResponse) {
				mp.ses.Debug(ctx, "check password succeeded")
			} else {
				return moerr.NewInternalError(ctx, "check password failed")
			}
		}
	}
	if err = mp.applyNegotiatedSessionCharset(ctx); err != nil {
		return err
	}
	ses.SetDatabaseName(normalizeSystemDatabaseName(mp.GetDatabaseName()))
	return nil
}

func (mp *MysqlProtocolImpl) HandleHandshake(ctx context.Context, payload []byte) (bool, error) {
	var err error
	if len(payload) < 2 {
		return false, moerr.NewInternalError(ctx, "received a broken response packet")
	}

	capabilities, _, ok := mp.io.ReadUint16(payload, 0)
	if !ok {
		return false, moerr.NewInternalError(ctx, "read capabilities from response packet failed")
	}

	if uint32(capabilities)&CLIENT_PROTOCOL_41 != 0 {
		var resp41 response41
		var ok2 bool
		mp.GetSession().Debug(ctx, "analyse handshake response")
		if ok2, resp41, err = mp.analyseHandshakeResponse41(ctx, payload); !ok2 {
			return false, err
		}

		// client ask server to upgradeTls
		if resp41.isAskForTlsHeader {
			return true, nil
		}

		nameAndCharset, admitted := lookupSupportedProtocolCollation(int(resp41.collationID))
		if !admitted {
			return false, moerr.NewInvalidInputf(ctx, "unsupported handshake character set %d", resp41.collationID)
		}
		mp.authResponse = resp41.authResponse
		mp.capability = mp.capability & resp41.capabilities
		mp.collationID = int(resp41.collationID)
		mp.collationName = nameAndCharset.collationName
		mp.charset = nameAndCharset.charset

		mp.maxClientPacketSize = resp41.maxPacketSize
		mp.username.Store(resp41.username)
		mp.database.Store(resp41.database)
		mp.connectAttrs = resp41.connectAttrs
	} else {
		var resp320 response320
		var ok2 bool
		if ok2, resp320, err = mp.analyseHandshakeResponse320(ctx, payload); !ok2 {
			return false, err
		}

		// client ask server to upgradeTls
		if resp320.isAskForTlsHeader {
			return true, nil
		}

		mp.authResponse = resp320.authResponse
		mp.capability = mp.capability & resp320.capabilities
		mp.collationID = int(Utf8mb4CollationID)
		mp.collationName = "utf8mb4_general_ci"
		mp.charset = "utf8mb4"

		mp.maxClientPacketSize = resp320.maxPacketSize
		mp.username.Store(resp320.username)
		mp.database.Store(resp320.database)
	}
	mp.loginMultiStatements = mp.capability & CLIENT_MULTI_STATEMENTS
	return false, nil
}

func (mp *MysqlProtocolImpl) Authenticate(ctx context.Context) error {
	ses := mp.GetSession()
	if ses == nil {
		return moerr.NewInternalError(ctx, "cannot authenticate without a session")
	}
	txnHandler := ses.GetTxnHandler()
	if txnHandler == nil {
		return moerr.NewInternalError(ctx, "cannot authenticate without a transaction handler")
	}
	ses.timestampMap[TSAuthenticateStart] = time.Now()
	defer func() {
		ses.timestampMap[TSAuthenticateEnd] = time.Now()
		v2.AuthenticateDurationHistogram.Observe(ses.timestampMap[TSAuthenticateEnd].Sub(ses.timestampMap[TSAuthenticateStart]).Seconds())
	}()

	ses.Debugf(ctx, "authenticate user")
	if err := mp.authenticateUser(ctx, mp.authResponse); err != nil {
		ses.Errorf(ctx, "authenticate user failed.error:%v", err)
		errorCode, sqlState, msg := RewriteError(err, mp.GetUserName())
		ses.timestampMap[TSSendErrPacketStart] = time.Now()
		err2 := mp.sendErrPacket(errorCode, sqlState, msg)
		ses.timestampMap[TSSendErrPacketEnd] = time.Now()
		v2.SendErrPacketDurationHistogram.Observe(ses.timestampMap[TSSendErrPacketEnd].Sub(ses.timestampMap[TSSendErrPacketStart]).Seconds())
		if err2 != nil {
			ses.Errorf(ctx, "send err packet failed.error:%v", err2)
			return err2
		}
		return err
	}

	ses.Debugf(ctx, "handle handshake end")
	ses.timestampMap[TSSendOKPacketStart] = time.Now()
	err := mp.WriteOK(0, 0, txnHandler.GetServerStatus(), 0, "")
	ses.timestampMap[TSSendOKPacketEnd] = time.Now()
	v2.SendOKPacketDurationHistogram.Observe(ses.timestampMap[TSSendOKPacketEnd].Sub(ses.timestampMap[TSSendOKPacketStart]).Seconds())
	ses.Debugf(ctx, "handle handshake response ok")
	if err != nil {
		return err
	}
	allowedPacketSize, err := ses.GetSessionSysVar("max_allowed_packet")
	if err != nil {
		return err
	}
	mp.tcpConn.allowedPacketSize = int(allowedPacketSize.(int64))
	return nil
}

// the server makes a handshake v10 packet
// return handshake packet
func (mp *MysqlProtocolImpl) makeHandshakeV10Payload() ([]byte, error) {
	mp.m.Lock()
	closed := mp.quit.Load()
	salt := append([]byte(nil), mp.salt...)
	mp.m.Unlock()
	if closed {
		return nil, moerr.NewInternalErrorNoCtx("connection closed before handshake")
	}
	if len(salt) != 20 {
		return nil, moerr.NewInternalErrorNoCtxf("invalid handshake salt length: %d", len(salt))
	}

	var data = make([]byte, HeaderOffset+256)
	var pos = HeaderOffset
	//int<1> protocol version
	pos = mp.io.WriteUint8(data, pos, clientProtocolVersion)

	pos = mp.writeStringNUL(data, pos, mp.SV.ServerVersionPrefix+serverVersion.Load().(string))

	//int<4> connection id
	pos = mp.io.WriteUint32(data, pos, mp.ConnectionID())

	//string[8] auth-plugin-data-part-1
	pos = mp.writeCountOfBytes(data, pos, salt[:8])

	//int<1> filler 0
	pos = mp.io.WriteUint8(data, pos, 0)

	//int<2>              capabilities flags (lower 2 bytes)
	pos = mp.io.WriteUint16(data, pos, uint16(mp.capability&0xFFFF))

	//int<1>              character set
	pos = mp.io.WriteUint8(data, pos, utf8mb4BinCollationID)

	//int<2>              status flags
	pos = mp.io.WriteUint16(data, pos, DefaultClientConnStatus)

	//int<2>              capabilities flags (upper 2 bytes)
	pos = mp.io.WriteUint16(data, pos, uint16((DefaultCapability>>16)&0xFFFF))

	if (DefaultCapability & CLIENT_PLUGIN_AUTH) != 0 {
		//int<1>              length of auth-plugin-data
		//set 21 always
		pos = mp.io.WriteUint8(data, pos, uint8(len(salt)+1))
	} else {
		//int<1>              [00]
		//set 0 always
		pos = mp.io.WriteUint8(data, pos, 0)
	}

	//string[10]     reserved (all [00])
	pos = mp.writeZeros(data, pos, 10)

	if (DefaultCapability & CLIENT_SECURE_CONNECTION) != 0 {
		//string[$len]   auth-plugin-data-part-2 ($len=MAX(13, length of auth-plugin-data - 8))
		pos = mp.writeCountOfBytes(data, pos, salt[8:])
		pos = mp.io.WriteUint8(data, pos, 0)
	}

	if (DefaultCapability & CLIENT_PLUGIN_AUTH) != 0 {
		//string[NUL]    auth-plugin name
		pos = mp.writeStringNUL(data, pos, AuthNativePassword)
	}

	return data[:pos], nil
}

// the server analyses handshake response41 info from the client
// return true - analysed successfully / false - failed ; response41 ; error
func (mp *MysqlProtocolImpl) analyseHandshakeResponse41(ctx context.Context, data []byte) (bool, response41, error) {
	var pos = 0
	var ok bool
	var info response41

	//int<4>             capabilities flags of the client, CLIENT_PROTOCOL_41 always set
	info.capabilities, pos, ok = mp.io.ReadUint32(data, pos)
	if !ok {
		return false, info, moerr.NewInternalError(ctx, "get capabilities failed")
	}

	if (info.capabilities & CLIENT_PROTOCOL_41) == 0 {
		return false, info, moerr.NewInternalError(ctx, "capabilities does not have protocol 41")
	}

	//int<4>             max-packet size
	//max size of a command packet that the client wants to send to the server
	info.maxPacketSize, pos, ok = mp.io.ReadUint32(data, pos)
	if !ok {
		return false, info, moerr.NewInternalError(ctx, "get max packet size failed")
	}

	//int<1>             character set
	//connection's default character set
	info.collationID, pos, ok = mp.io.ReadUint8(data, pos)
	if !ok {
		return false, info, moerr.NewInternalError(ctx, "get character set failed")
	}

	if pos+22 >= len(data) {
		return false, info, moerr.NewInternalError(ctx, "skip reserved failed")
	}
	//string[23]         reserved (all [0])
	//just skip it
	pos += 23

	// if client reply for upgradeTls, then data will contains header only.
	if pos == len(data) && (info.capabilities&CLIENT_SSL) != 0 {
		info.isAskForTlsHeader = true
		return true, info, nil
	}

	//string[NUL]        username
	info.username, pos, ok = mp.readStringNUL(data, pos)
	if !ok {
		return false, info, moerr.NewInternalError(ctx, "get username failed")
	}

	/*
		if capabilities & CLIENT_PLUGIN_AUTH_LENENC_CLIENT_DATA {
			lenenc-int         length of auth-response
			string[n]          auth-response
		} else if capabilities & CLIENT_SECURE_CONNECTION {
			int<1>             length of auth-response
			string[n]           auth-response
		} else {
			string[NUL]        auth-response
		}
	*/
	if (info.capabilities & CLIENT_PLUGIN_AUTH_LENENC_CLIENT_DATA) != 0 {
		var l uint64
		l, pos, ok = mp.readIntLenEnc(data, pos)
		if !ok {
			return false, info, moerr.NewInternalError(ctx, "get length of auth-response failed")
		}
		info.authResponse, pos, ok = mp.readCountOfBytes(data, pos, int(l))
		if !ok {
			return false, info, moerr.NewInternalError(ctx, "get auth-response failed")
		}
	} else if (info.capabilities & CLIENT_SECURE_CONNECTION) != 0 {
		var l uint8
		l, pos, ok = mp.io.ReadUint8(data, pos)
		if !ok {
			return false, info, moerr.NewInternalError(ctx, "get length of auth-response failed")
		}
		info.authResponse, pos, ok = mp.readCountOfBytes(data, pos, int(l))
		if !ok {
			return false, info, moerr.NewInternalError(ctx, "get auth-response failed")
		}
	} else {
		var auth string
		auth, pos, ok = mp.readStringNUL(data, pos)
		if !ok {
			return false, info, moerr.NewInternalError(ctx, "get auth-response failed")
		}
		info.authResponse = []byte(auth)
	}

	if (info.capabilities & CLIENT_CONNECT_WITH_DB) != 0 {
		info.database, pos, ok = mp.readStringNUL(data, pos)
		if !ok {
			return false, info, moerr.NewInternalError(ctx, "get database failed")
		}
	}

	if (info.capabilities & CLIENT_PLUGIN_AUTH) != 0 {
		info.clientPluginName, pos, ok = mp.readStringNUL(data, pos)
		if !ok {
			return false, info, moerr.NewInternalError(ctx, "get auth plugin name failed")
		}

		//to switch authenticate method
		if info.clientPluginName != AuthNativePassword {
			var err error
			if info.authResponse, err = mp.negotiateAuthenticationMethod(ctx); err != nil {
				return false, info, moerr.NewInternalErrorf(ctx, "negotiate authentication method failed. error:%v", err)
			}
			info.clientPluginName = AuthNativePassword
		}
	}

	// client connection attributes
	info.connectAttrs = make(map[string]string)
	if info.capabilities&CLIENT_CONNECT_ATTRS != 0 {
		var l uint64
		var ok bool
		l, pos, ok = mp.readIntLenEnc(data, pos)
		if !ok {
			return false, info, moerr.NewInternalError(ctx, "get length of client-connect-attrs failed")
		}
		endPos := pos + int(l)
		var key, value string
		for pos < endPos {
			key, pos, ok = mp.readStringLenEnc(data, pos)
			if !ok {
				return false, info, moerr.NewInternalError(ctx, "get connect-attrs key failed")
			}
			value, pos, ok = mp.readStringLenEnc(data, pos)
			if !ok {
				return false, info, moerr.NewInternalError(ctx, "get connect-attrs value failed")
			}
			info.connectAttrs[key] = value
		}
	}

	return true, info, nil
}

// the server analyses handshake response320 info from the old client
// return true - analysed successfully / false - failed ; response320 ; error
func (mp *MysqlProtocolImpl) analyseHandshakeResponse320(ctx context.Context, data []byte) (bool, response320, error) {
	var pos = 0
	var ok bool
	var info response320
	var capa uint16

	//int<2>             capabilities flags, CLIENT_PROTOCOL_41 never set
	capa, pos, ok = mp.io.ReadUint16(data, pos)
	if !ok {
		return false, info, moerr.NewInternalError(ctx, "get capabilities failed")
	}
	info.capabilities = uint32(capa)

	if pos+2 >= len(data) {
		return false, info, moerr.NewInternalError(ctx, "get max-packet-size failed")
	}

	//int<3>             max-packet size
	//max size of a command packet that the client wants to send to the server
	info.maxPacketSize = uint32(data[pos]) | uint32(data[pos+1])<<8 | uint32(data[pos+2])<<16
	pos += 3

	// if client reply for upgradeTls, then data will contains header only.
	if pos == len(data) && (info.capabilities&CLIENT_SSL) != 0 {
		info.isAskForTlsHeader = true
		return true, info, nil
	}

	//string[NUL]        username
	info.username, pos, ok = mp.readStringNUL(data, pos)
	if !ok {
		return false, info, moerr.NewInternalError(ctx, "get username failed")
	}

	if (info.capabilities & CLIENT_CONNECT_WITH_DB) != 0 {
		var auth string
		auth, pos, ok = mp.readStringNUL(data, pos)
		if !ok {
			return false, info, moerr.NewInternalError(ctx, "get auth-response failed")
		}
		info.authResponse = []byte(auth)

		info.database, _, ok = mp.readStringNUL(data, pos)
		if !ok {
			return false, info, moerr.NewInternalError(ctx, "get database failed")
		}
	} else {
		info.authResponse, _, ok = mp.readCountOfBytes(data, pos, len(data)-pos)
		if !ok {
			return false, info, moerr.NewInternalError(ctx, "get auth-response failed")
		}
	}

	return true, info, nil
}

// the server makes a AuthSwitchRequest that asks the client to authenticate the data with new method
func (mp *MysqlProtocolImpl) makeAuthSwitchRequestPayload(authMethodName string) []byte {
	data := make([]byte, HeaderOffset+1+len(authMethodName)+1+len(mp.GetSalt())+1)
	pos := HeaderOffset
	pos = mp.io.WriteUint8(data, pos, defines.EOFHeader)
	pos = mp.writeStringNUL(data, pos, authMethodName)
	pos = mp.writeCountOfBytes(data, pos, mp.GetSalt())
	pos = mp.io.WriteUint8(data, pos, 0)
	return data[:pos]
}

// the server can send AuthSwitchRequest to ask client to use designated authentication method,
// if both server and client support CLIENT_PLUGIN_AUTH capability.
// return data authenticated with new method
func (mp *MysqlProtocolImpl) negotiateAuthenticationMethod(ctx context.Context) ([]byte, error) {
	var err error
	aswPkt := mp.makeAuthSwitchRequestPayload(AuthNativePassword)
	err = mp.writePackets(aswPkt)
	if err != nil {
		return nil, err
	}

	data, err := mp.tcpConn.Read()
	if err != nil {
		return nil, err
	}

	if data == nil {
		return nil, moerr.NewInternalError(ctx, "packet is null")
	}

	return data, nil
}

// extendStatus extends a flag to the status variable.
// SERVER_QUERY_WAS_SLOW and SERVER_STATUS_NO_GOOD_INDEX_USED is not used in other modules,
// so we use it to mark the packet MUST be OK/EOF.
func extendStatus(old uint16) uint16 {
	return old | SERVER_QUERY_WAS_SLOW | SERVER_STATUS_NO_GOOD_INDEX_USED
}

// responseStatus derives DBAPI escaping mode from the executing session, so
// SET/reset cannot leave a second cached mode behind. The pre-authentication
// handshake has no authenticated tenant mode.
func (mp *MysqlProtocolImpl) responseStatus(status uint16) uint16 {
	status &^= SERVER_STATUS_NO_BACKSLASH_ESCAPES
	if ses := mp.GetSession(); ses != nil && ses.sqlModeParserFlags()&mysql.SQLModeFlags(mysql.SQLModeNoBackslashEscapes) != 0 {
		status |= SERVER_STATUS_NO_BACKSLASH_ESCAPES
	}
	return status
}

// make a OK packet
func (mp *MysqlProtocolImpl) makeOKPayload(affectedRows, lastInsertId uint64, statusFlags, warnings uint16, message string) []byte {
	data := make([]byte, HeaderOffset+128+len(message)+10)
	var pos = HeaderOffset
	pos = mp.io.WriteUint8(data, pos, defines.OKHeader)
	pos = mp.writeIntLenEnc(data, pos, affectedRows)
	pos = mp.writeIntLenEnc(data, pos, lastInsertId)
	statusFlags = extendStatus(statusFlags)
	if (mp.capability & CLIENT_PROTOCOL_41) != 0 {
		pos = mp.io.WriteUint16(data, pos, statusFlags)
		pos = mp.io.WriteUint16(data, pos, warnings)
	} else if (mp.capability & CLIENT_TRANSACTIONS) != 0 {
		pos = mp.io.WriteUint16(data, pos, statusFlags)
	}

	if mp.capability&CLIENT_SESSION_TRACK != 0 {
		//TODO:implement it
	} else {
		//string<lenenc> instead of string<EOF> in the manual of mysql
		pos = mp.writeStringLenEnc(data, pos, message)
		return data[:pos]
	}
	return data[:pos]
}

func (mp *MysqlProtocolImpl) makeOKPayloadWithEof(affectedRows, lastInsertId uint64, statusFlags, warnings uint16, message string) []byte {
	data := make([]byte, HeaderOffset+128+len(message)+10)
	var pos = HeaderOffset
	pos = mp.io.WriteUint8(data, pos, defines.EOFHeader)
	pos = mp.writeIntLenEnc(data, pos, affectedRows)
	pos = mp.writeIntLenEnc(data, pos, lastInsertId)
	if (mp.capability & CLIENT_PROTOCOL_41) != 0 {
		pos = mp.io.WriteUint16(data, pos, statusFlags)
		pos = mp.io.WriteUint16(data, pos, warnings)
	} else if (mp.capability & CLIENT_TRANSACTIONS) != 0 {
		pos = mp.io.WriteUint16(data, pos, statusFlags)
	}

	if mp.capability&CLIENT_SESSION_TRACK != 0 {
		//TODO:implement it
	} else {
		//string<lenenc> instead of string<EOF> in the manual of mysql
		pos = mp.writeStringLenEnc(data, pos, message)
		return data[:pos]
	}
	return data[:pos]
}

func (mp *MysqlProtocolImpl) makeLocalInfileRequestPayload(filename string) []byte {
	data := make([]byte, HeaderOffset+1+len(filename)+1)
	pos := HeaderOffset
	pos = mp.io.WriteUint8(data, pos, defines.LocalInFileHeader)
	pos = mp.writeStringFix(data, pos, filename, len(filename))
	return data[:pos]
}

// makeStatisticsPayload builds the COM_STATISTICS response: a single packet
// whose body is the statistics text as string<EOF>, without any header byte.
func (mp *MysqlProtocolImpl) makeStatisticsPayload(stats string) []byte {
	data := make([]byte, HeaderOffset+len(stats))
	pos := HeaderOffset
	pos = mp.writeStringFix(data, pos, stats, len(stats))
	return data[:pos]
}

func (mp *MysqlProtocolImpl) WriteLocalInfileRequest(filename string) error {
	req := mp.makeLocalInfileRequestPayload(filename)
	return mp.writePackets(req)
}

func (mp *MysqlProtocolImpl) sendOKPacketWithEof(affectedRows, lastInsertId uint64, status, warnings uint16, message string) error {
	okPkt := mp.makeOKPayloadWithEof(affectedRows, lastInsertId, status, warnings, message)
	return mp.writePackets(okPkt)
}

// send OK packet to the client
func (mp *MysqlProtocolImpl) sendOKPacket(affectedRows, lastInsertId uint64, status, warnings uint16, message string) error {
	okPkt := mp.makeOKPayload(affectedRows, lastInsertId, status, warnings, message)
	return mp.writePackets(okPkt)
}

// make Err packet
func (mp *MysqlProtocolImpl) makeErrPayload(errorCode uint16, sqlState, errorMessage string) []byte {
	data := make([]byte, HeaderOffset+9+len(errorMessage))
	pos := HeaderOffset
	pos = mp.io.WriteUint8(data, pos, defines.ErrHeader)
	pos = mp.io.WriteUint16(data, pos, errorCode)
	if mp.capability&CLIENT_PROTOCOL_41 != 0 {
		pos = mp.io.WriteUint8(data, pos, '#')
		if len(sqlState) < 5 {
			stuff := "      "
			sqlState += stuff[:5-len(sqlState)]
		}
		pos = mp.writeStringFix(data, pos, sqlState, 5)
	}
	pos = mp.writeStringFix(data, pos, errorMessage, len(errorMessage))
	return data[:pos]
}

/*
the server sends the Error packet

information from https://dev.mysql.com/doc/mysql-errors/8.0/en/server-error-reference.html
mysql version 8.0.23
usually it is in the directory /usr/local/include/mysql/mysqld_error.h

Error information includes several elements: an error code, SQLSTATE value, and message string.

	Error code: This value is numeric. It is MySQL-specific and is not portable to other database systems.
	SQLSTATE value: This value is a five-character string (for example, '42S02'). SQLSTATE values are taken from ANSI SQL and ODBC and are more standardized than the numeric error codes.
	Message string: This string provides a textual description of the error.
*/
func (mp *MysqlProtocolImpl) sendErrPacket(errorCode uint16, sqlState, errorMessage string) error {
	if mp.ses != nil {
		mp.ses.appendErrorDiagnostic(errorCode, errorMessage)
	}
	return mp.sendErrPacketWithoutDiagnostic(errorCode, sqlState, errorMessage)
}

func (mp *MysqlProtocolImpl) sendErrPacketWithoutDiagnostic(errorCode uint16, sqlState, errorMessage string) error {
	errPkt := mp.makeErrPayload(errorCode, sqlState, errorMessage)
	return mp.writePackets(errPkt)
}

func (mp *MysqlProtocolImpl) makeEOFPayload(warnings, status uint16) []byte {
	data := make([]byte, HeaderOffset+10)
	pos := HeaderOffset
	pos = mp.io.WriteUint8(data, pos, defines.EOFHeader)
	if mp.capability&CLIENT_PROTOCOL_41 != 0 {
		pos = mp.io.WriteUint16(data, pos, warnings)
		pos = mp.io.WriteUint16(data, pos, status)
	}
	return data[:pos]
}

func (mp *MysqlProtocolImpl) sendEOFPacket(warnings, status uint16) error {
	data := mp.makeEOFPayload(warnings, status)
	return mp.writePackets(data)
}

func (mp *MysqlProtocolImpl) SendEOFPacketIf(warnings, status uint16) error {
	status = mp.responseStatus(status)
	//If the CLIENT_DEPRECATE_EOF client capabilities flag is not set, EOF_Packet
	if mp.capability&CLIENT_DEPRECATE_EOF == 0 {
		return mp.sendEOFPacket(warnings, status)
	} else {
		return mp.tcpConn.Flush()
	}
}

// the OK or EOF packet
// thread safe
func (mp *MysqlProtocolImpl) sendEOFOrOkPacket(warnings, status uint16) error {
	//If the CLIENT_DEPRECATE_EOF client capabilities flag is set, OK_Packet; else EOF_Packet.
	if mp.capability&CLIENT_DEPRECATE_EOF != 0 {
		return mp.sendOKPacketWithEof(0, 0, status, 0, "")
	} else {
		return mp.sendEOFPacket(warnings, status)
	}
}

func setColLength(column *MysqlColumn, width int32) {
	column.length = column.columnType.GetLength(width)
}

func setColFlag(column *MysqlColumn, col *planPb.ColDef) {
	if col == nil {
		return
	}
	if col.NotNull || col.Typ.NotNullable {
		column.flag |= uint16(defines.NOT_NULL_FLAG)
	}
	if col.Primary {
		column.flag |= uint16(defines.PRI_KEY_FLAG)
	}
	if col.Unique {
		column.flag |= uint16(defines.UNIQUE_KEY_FLAG)
	}
	if col.MultipleKey {
		column.flag |= uint16(defines.MULTIPLE_KEY_FLAG)
	}
	if column.auto_incr {
		column.flag |= uint16(defines.AUTO_INCREMENT_FLAG)
	}
}

func setCharacter(column *MysqlColumn) {
	switch column.columnType {
	// blob type should use 0x3f to show the binary data
	case defines.MYSQL_TYPE_VARCHAR, defines.MYSQL_TYPE_STRING, defines.MYSQL_TYPE_TEXT:
		column.SetCharset(charsetVarchar)
	case defines.MYSQL_TYPE_VAR_STRING:
		column.SetCharset(charsetVarchar)
	default:
		column.SetCharset(charsetBinary)
	}
}

// make the column information with the format of column definition41
func (mp *MysqlProtocolImpl) makeColumnDefinition41Payload(column *MysqlColumn, cmd int) []byte {
	space := HeaderOffset + 8*9 + //lenenc bytes of 8 fields
		21 + //fixed-length fields
		3 + // catalog "def"
		len(column.Schema()) +
		len(column.Table()) +
		len(column.OrgTable()) +
		len(column.Name()) +
		len(column.OrgName()) +
		len(column.DefaultValue()) +
		100 // for safe

	data := make([]byte, space)
	pos := HeaderOffset

	//lenenc_str     catalog(always "def")
	pos = mp.writeStringLenEnc(data, pos, "def")

	//lenenc_str     schema
	pos = mp.writeStringLenEnc(data, pos, column.Schema())

	//lenenc_str     table
	pos = mp.writeStringLenEnc(data, pos, column.Table())

	//lenenc_str     org_table
	pos = mp.writeStringLenEnc(data, pos, column.OrgTable())

	//lenenc_str     name
	pos = mp.writeStringLenEnc(data, pos, column.Name())

	//lenenc_str     org_name
	pos = mp.writeStringLenEnc(data, pos, column.OrgName())

	//lenenc_int     length of fixed-length fields [0c]
	pos = mp.io.WriteUint8(data, pos, 0x0c)

	if column.ColumnType() == defines.MYSQL_TYPE_BOOL {
		//int<2>              character set
		pos = mp.io.WriteUint16(data, pos, charsetBinary)
		//int<4>              column length
		columnLength := uint32(boolColumnLength)
		if column.Length() != 0 && column.Length() != boolColumnLength {
			// Computed BOOL results use a non-one TINYINT display width. MySQL
			// clients (notably Connector/J) use a one-byte width to infer
			// pseudo-BOOLEAN values; preserving the computed width keeps these
			// results numeric while native BOOLEAN columns retain BOOL metadata.
			columnLength = column.Length()
		}
		pos = mp.io.WriteUint32(data, pos, columnLength)
		//int<1>              type
		pos = mp.io.WriteUint8(data, pos, uint8(defines.MYSQL_TYPE_TINY))
	} else {
		//int<2>              character set
		pos = mp.io.WriteUint16(data, pos, column.Charset())
		//int<4>              column length
		pos = mp.io.WriteUint32(data, pos, column.Length())
		//int<1>              type
		wireType := column.ColumnType()
		if wireType == defines.MYSQL_TYPE_DECIMAL {
			// MySQL clients expect the modern NEWDECIMAL identifier for decimal
			// results. The legacy DECIMAL identifier stays on the internal
			// column (row encoders, export and materialization dispatch on it);
			// translation happens only at this wire boundary.
			wireType = defines.MYSQL_TYPE_NEWDECIMAL
		}
		pos = mp.io.WriteUint8(data, pos, uint8(wireType))
	}

	//int<2>              flags
	pos = mp.io.WriteUint16(data, pos, column.Flag())

	//int<1>              decimals
	pos = mp.io.WriteUint8(data, pos, column.Decimal())

	//int<2>              filler [00] [00]
	pos = mp.io.WriteUint16(data, pos, 0)

	if CommandType(cmd) == COM_FIELD_LIST {
		pos = mp.writeIntLenEnc(data, pos, uint64(len(column.DefaultValue())))
		pos = mp.writeCountOfBytes(data, pos, column.DefaultValue())
	}

	return data[:pos]
}

func (mp *MysqlProtocolImpl) MakeColumnDefData(ctx context.Context, columns []*planPb.ColDef, directIntegerLengths ...uint32) ([][]byte, error) {
	numColumns := len(columns)
	colDefData := make([][]byte, 0, numColumns)
	for i := 0; i < numColumns; i++ {
		column, err := colDef2MysqlColumn(ctx, columns[i])
		if err != nil {
			return nil, err
		}
		applyDirectIntegerResultMetadata(column, directIntegerLengths, i)
		colDefPacket := mp.makeColumnDefinition41Payload(column, int(COM_STMT_PREPARE))
		colDefData = append(colDefData, colDefPacket)
	}
	return colDefData, nil
}

// SendColumnDefinitionPacket the server send the column definition to the client
func (mp *MysqlProtocolImpl) SendColumnDefinitionPacket(ctx context.Context, column Column, cmd int) ([]byte, error) {
	mysqlColumn, ok := column.(*MysqlColumn)
	if !ok {
		return nil, moerr.NewInternalError(ctx, "sendColumn need MysqlColumn")
	}

	var data []byte
	if mp.capability&CLIENT_PROTOCOL_41 != 0 {
		data = mp.makeColumnDefinition41Payload(mysqlColumn, cmd)
	}

	return data, mp.appendPacket(data)
}

// SendColumnCountPacket makes the column count packet
func (mp *MysqlProtocolImpl) SendColumnCountPacket(count uint64) error {
	data := make([]byte, HeaderOffset+20)
	pos := HeaderOffset
	pos = mp.writeIntLenEnc(data, pos, count)
	return mp.appendPacket(data[:pos])
}

func (mp *MysqlProtocolImpl) sendColumns(ctx context.Context, mrs *MysqlResultSet, cmd int, warnings, status uint16) error {
	//column_count * Protocol::ColumnDefinition packets
	for i := uint64(0); i < mrs.GetColumnCount(); i++ {
		var col Column
		col, err := mrs.GetColumn(ctx, i)
		if err != nil {
			return err
		}

		_, err = mp.SendColumnDefinitionPacket(ctx, col, cmd)
		if err != nil {
			return err
		}
	}

	//If the CLIENT_DEPRECATE_EOF client capabilities flag is not set, EOF_Packet
	if mp.capability&CLIENT_DEPRECATE_EOF == 0 {
		err := mp.sendEOFPacket(warnings, status)
		if err != nil {
			return err
		}
	}
	return nil
}
func (mp *MysqlProtocolImpl) appendNullBitMap(mrs *MysqlResultSet, columnsLength, rowIdx uint64) error {
	buffer := mp.binaryNullBuffer[:0]

	numBytes4Null := (columnsLength + 7 + 2) / 8
	for i := uint64(0); i < numBytes4Null; i++ {
		buffer = append(buffer, 0)
	}
	for i := uint64(0); i < columnsLength; i++ {
		if isNil, err := mrs.ColumnIsNull(mp.ctx, rowIdx, i); err != nil {
			return err
		} else if isNil {
			bytePos := (i + 2) / 8
			bitPos := byte((i + 2) % 8)
			idx := int(bytePos)
			buffer[idx] |= 1 << bitPos
			continue
		}
	}
	err := mp.append(buffer...)
	if err != nil {
		return err
	}
	return nil
}

func (mp *MysqlProtocolImpl) appendNullBitMap2(mrs *MysqlResultSet, colSlices *ColumnSlices, columnsLength, rowIdx uint64) error {
	buffer := mp.binaryNullBuffer[:0]

	numBytes4Null := (columnsLength + 7 + 2) / 8
	for i := uint64(0); i < numBytes4Null; i++ {
		buffer = append(buffer, 0)
	}
	for i := uint64(0); i < columnsLength; i++ {
		if colSlices.IsNull(int(rowIdx), int(i)) {
			bytePos := (i + 2) / 8
			bitPos := byte((i + 2) % 8)
			idx := int(bytePos)
			buffer[idx] |= 1 << bitPos
			continue
		}
	}
	err := mp.append(buffer...)
	if err != nil {
		return err
	}
	return nil
}

// the server convert every row of the result set into the format that mysql protocol needs
func (mp *MysqlProtocolImpl) appendResultSetBinaryRow(mrs *MysqlResultSet, rowIdx uint64) error {
	err := mp.beginPacket()
	if err != nil {
		return err
	}
	err = mp.append(defines.OKHeader) // append OkHeader
	if err != nil {
		return err
	}
	columnsLength := mrs.GetColumnCount()
	// get null buffer
	err = mp.appendNullBitMap(mrs, columnsLength, rowIdx)
	if err != nil {
		return err
	}

	for i := uint64(0); i < columnsLength; i++ {
		if isNil, err := mrs.ColumnIsNull(mp.ctx, rowIdx, i); err != nil {
			return err
		} else if isNil {
			continue
		}

		column, err := mrs.GetColumn(mp.ctx, uint64(i))
		if err != nil {
			return err
		}
		mysqlColumn, ok := column.(*MysqlColumn)
		if !ok {
			return moerr.NewInternalError(mp.ctx, "sendColumn need MysqlColumn")
		}

		switch mysqlColumn.ColumnType() {
		case defines.MYSQL_TYPE_BOOL:
			if value, err := mrs.GetInt64(mp.ctx, rowIdx, i); err != nil {
				return err
			} else {
				err = mp.appendUint8(uint8(value))
				if err != nil {
					return err
				}
			}
		case defines.MYSQL_TYPE_TINY:
			if value, err := mrs.GetInt64(mp.ctx, rowIdx, i); err != nil {
				return err
			} else {
				err = mp.appendUint8(uint8(value))
				if err != nil {
					return err
				}
			}
		case defines.MYSQL_TYPE_SHORT, defines.MYSQL_TYPE_YEAR:
			if value, err := mrs.GetInt64(mp.ctx, rowIdx, i); err != nil {
				return err
			} else {
				err = mp.appendUint16(uint16(value))
				if err != nil {
					return err
				}
			}
		case defines.MYSQL_TYPE_INT24, defines.MYSQL_TYPE_LONG:
			if value, err := mrs.GetInt64(mp.ctx, rowIdx, i); err != nil {
				return err
			} else {
				err = mp.appendUint32(uint32(value))
				if err != nil {
					return err
				}
			}
		case defines.MYSQL_TYPE_LONGLONG:
			if value, err := mrs.GetUint64(mp.ctx, rowIdx, i); err != nil {
				return err
			} else {
				err = mp.appendUint64(value)
				if err != nil {
					return err
				}
			}
		case defines.MYSQL_TYPE_BIT:
			if value, err := mrs.GetUint64(mp.ctx, rowIdx, i); err != nil {
				return err
			} else {
				bitLength := mysqlColumn.ColumnImpl.Length()
				byteLength := (bitLength + 7) / 8
				b := types.EncodeUint64(&value)[:byteLength]
				slices.Reverse(b) //nolint:govet // inline: cannot inline generic slices.Reverse (type-param inference unsupported)
				err = AppendCountOfBytesLenEnc(mp, b)
				if err != nil {
					return err
				}
			}
		case defines.MYSQL_TYPE_FLOAT:
			if value, err := mrs.GetValue(mp.ctx, rowIdx, i); err != nil {
				return err
			} else {
				switch v := value.(type) {
				case float32:
					err = mp.appendUint32(math.Float32bits(v))
					if err != nil {
						return err
					}
				case float64:
					err = mp.appendUint32(math.Float32bits(float32(v)))
					if err != nil {
						return err
					}
				default:
				}
			}
		case defines.MYSQL_TYPE_DOUBLE:
			if value, err := mrs.GetValue(mp.ctx, rowIdx, i); err != nil {
				return err
			} else {
				switch v := value.(type) {
				case float32:
					err = mp.appendUint64(math.Float64bits(float64(v)))
					if err != nil {
						return err
					}
				case float64:
					err = mp.appendUint64(math.Float64bits(v))
					if err != nil {
						return err
					}
				default:
				}
			}

			// Preserve raw bytes for binary values, including legacy vectors
			// described as MYSQL_TYPE_VARCHAR.
		case defines.MYSQL_TYPE_GEOMETRY:
			if err := mp.appendGeometryValue(mrs, rowIdx, i, mysqlColumn.geometrySourceType()); err != nil {
				return err
			}
		case defines.MYSQL_TYPE_VARCHAR, defines.MYSQL_TYPE_VAR_STRING, defines.MYSQL_TYPE_STRING,
			defines.MYSQL_TYPE_BLOB, defines.MYSQL_TYPE_TINY_BLOB, defines.MYSQL_TYPE_MEDIUM_BLOB, defines.MYSQL_TYPE_LONG_BLOB,
			defines.MYSQL_TYPE_TEXT, defines.MYSQL_TYPE_JSON:
			if value, err := mrs.GetValue(mp.ctx, rowIdx, i); err != nil {
				return err
			} else {
				switch realVal := value.(type) {
				case []byte:
					err = AppendCountOfBytesLenEnc(mp, realVal)
					if err != nil {
						return err
					}
				case string:
					err = AppendStringLenEnc(mp, realVal)
					if err != nil {
						return err
					}
				default:
					if value2, err3 := mrs.GetString(mp.ctx, rowIdx, i); err3 != nil {
						return err3
					} else {
						err = AppendStringLenEnc(mp, value2)
						if err != nil {
							return err
						}
					}
				}
			}
		// TODO: some type, we use string now. someday need fix it
		case defines.MYSQL_TYPE_DECIMAL:
			if value, err := mrs.GetString(mp.ctx, rowIdx, i); err != nil {
				return err
			} else {
				err = mp.appendStringLenEnc(padZerofillDecimalText(value, mysqlColumn.zerofillPadDigitsForRender()))
				if err != nil {
					return err
				}
			}
		case defines.MYSQL_TYPE_UUID:
			if value, err := mrs.GetString(mp.ctx, rowIdx, i); err != nil {
				return err
			} else {
				err = mp.appendStringLenEnc(value)
				if err != nil {
					return err
				}
			}
		case defines.MYSQL_TYPE_DATE:
			if value, err := mrs.GetValue(mp.ctx, rowIdx, i); err != nil {
				return err
			} else {
				err = mp.appendDate(value.(types.Date))
				if err != nil {
					return err
				}
			}
		case defines.MYSQL_TYPE_TIME:
			if value, err := mrs.GetString(mp.ctx, rowIdx, i); err != nil {
				return err
			} else {
				var t types.Time
				var err error
				idx := strings.Index(value, ".")
				if idx == -1 {
					t, err = types.ParseTime(value, 0)
					if err != nil {
						return err
					}
				} else {
					t, err = types.ParseTime(value, int32(len(value)-idx-1))
					if err != nil {
						return err
					}
				}
				err = mp.appendTime(t)
				if err != nil {
					return err
				}
			}
		case defines.MYSQL_TYPE_DATETIME, defines.MYSQL_TYPE_TIMESTAMP:
			if value, err := mrs.GetString(mp.ctx, rowIdx, i); err != nil {
				return err
			} else {
				var dt types.Datetime
				var err error
				idx := strings.Index(value, ".")
				if idx == -1 {
					dt, err = types.ParseDatetime(value, 0)
					if err != nil {
						return err
					}
				} else {
					dt, err = types.ParseDatetime(value, int32(len(value)-idx-1))
					if err != nil {
						return err
					}
				}
				err = mp.appendDatetime(dt)
				if err != nil {
					return err
				}
			}
		default:
			return moerr.NewInternalError(mp.ctx, "type is not supported in binary text result row")
		}
	}

	err = mp.finishedPacket()
	if err != nil {
		return err
	}
	return nil
}

// the server convert every row of the result set into the format that mysql protocol needs
func (mp *MysqlProtocolImpl) appendResultSetTextRow(mrs *MysqlResultSet, r uint64) error {
	err := mp.beginPacket()
	if err != nil {
		return err
	}
	for i := uint64(0); i < mrs.GetColumnCount(); i++ {
		column, err := mrs.GetColumn(mp.ctx, i)
		if err != nil {
			return err
		}
		mysqlColumn, ok := column.(*MysqlColumn)
		if !ok {
			return moerr.NewInternalError(mp.ctx, "sendColumn need MysqlColumn")
		}

		if isNil, err1 := mrs.ColumnIsNull(mp.ctx, r, i); err1 != nil {
			return err1
		} else if isNil {
			//NULL is sent as 0xfb
			err = mp.appendUint8(0xFB)
			if err != nil {
				return err
			}
			continue
		}

		switch mysqlColumn.ColumnType() {
		case defines.MYSQL_TYPE_BOOL:
			if value, err2 := mrs.GetInt64(mp.ctx, r, i); err2 != nil {
				return err2
			} else {
				err = mp.appendStringLenEncOfInt64(value)
				if err != nil {
					return err
				}
			}
		case defines.MYSQL_TYPE_BIT:
			if value, err2 := mrs.GetUint64(mp.ctx, r, i); err2 != nil {
				return err2
			} else {
				bitLength := mysqlColumn.ColumnImpl.Length()
				byteLength := (bitLength + 7) / 8
				b := types.EncodeUint64(&value)[:byteLength]
				slices.Reverse(b) //nolint:govet // inline: cannot inline generic slices.Reverse (type-param inference unsupported)
				err = mp.appendStringLenEnc(string(b))
				if err != nil {
					return err
				}
			}
		case defines.MYSQL_TYPE_DECIMAL:
			if value, err2 := mrs.GetString(mp.ctx, r, i); err2 != nil {
				return err2
			} else {
				err = mp.appendStringLenEnc(padZerofillDecimalText(value, mysqlColumn.zerofillPadDigitsForRender()))
				if err != nil {
					return err
				}
			}
		case defines.MYSQL_TYPE_UUID:
			if value, err2 := mrs.GetString(mp.ctx, r, i); err2 != nil {
				return err2
			} else {
				err = mp.appendStringLenEnc(value)
				if err != nil {
					return err
				}
			}
		case defines.MYSQL_TYPE_TINY, defines.MYSQL_TYPE_SHORT, defines.MYSQL_TYPE_INT24, defines.MYSQL_TYPE_LONG, defines.MYSQL_TYPE_YEAR:
			if value, err2 := mrs.GetInt64(mp.ctx, r, i); err2 != nil {
				return err2
			} else {
				if mysqlColumn.ColumnType() == defines.MYSQL_TYPE_YEAR {
					if value == 0 {
						err = mp.appendStringLenEnc("0000")
						if err != nil {
							return err
						}
					} else {
						err = mp.appendStringLenEncOfInt64(value)
						if err != nil {
							return err
						}
					}
				} else {
					err = mp.appendStringLenEncOfInt64(value)
					if err != nil {
						return err
					}
				}
			}
		case defines.MYSQL_TYPE_FLOAT:
			if value, err := mrs.GetValue(mp.ctx, r, i); err != nil {
				return err
			} else {
				switch v := value.(type) {
				case float32:
					err = mp.appendStringLenEncOfFloat64(float64(v), 32)
					if err != nil {
						return err
					}
				case float64:
					err = mp.appendStringLenEncOfFloat64(v, 32)
					if err != nil {
						return err
					}
				default:
				}
			}
		case defines.MYSQL_TYPE_DOUBLE:
			if value, err := mrs.GetValue(mp.ctx, r, i); err != nil {
				return err
			} else {
				switch v := value.(type) {
				case float32:
					err = mp.appendStringLenEncOfFloat64(float64(v), 64)
					if err != nil {
						return err
					}
				case float64:
					err = mp.appendStringLenEncOfFloat64(v, 64)
					if err != nil {
						return err
					}
				default:
				}
			}
		case defines.MYSQL_TYPE_LONGLONG:
			if uint32(mysqlColumn.Flag())&defines.UNSIGNED_FLAG != 0 {
				if value, err2 := mrs.GetUint64(mp.ctx, r, i); err2 != nil {
					return err2
				} else {
					err = mp.appendStringLenEncOfUint64(value)
					if err != nil {
						return err
					}
				}
			} else {
				if value, err2 := mrs.GetInt64(mp.ctx, r, i); err2 != nil {
					return err2
				} else {
					err = mp.appendStringLenEncOfInt64(value)
					if err != nil {
						return err
					}
				}
			}
			// Preserve raw bytes for binary values, including legacy vectors
			// described as MYSQL_TYPE_VARCHAR.
		case defines.MYSQL_TYPE_GEOMETRY:
			if err := mp.appendGeometryValue(mrs, r, i, mysqlColumn.geometrySourceType()); err != nil {
				return err
			}
		case defines.MYSQL_TYPE_VARCHAR, defines.MYSQL_TYPE_VAR_STRING, defines.MYSQL_TYPE_STRING,
			defines.MYSQL_TYPE_BLOB, defines.MYSQL_TYPE_TINY_BLOB, defines.MYSQL_TYPE_MEDIUM_BLOB, defines.MYSQL_TYPE_LONG_BLOB,
			defines.MYSQL_TYPE_TEXT, defines.MYSQL_TYPE_JSON:
			if value, err2 := mrs.GetValue(mp.ctx, r, i); err2 != nil {
				return err2
			} else {
				switch realVal := value.(type) {
				case []byte:
					err = AppendCountOfBytesLenEnc(mp, realVal)
					if err != nil {
						return err
					}
				case string:
					err = AppendStringLenEnc(mp, realVal)
					if err != nil {
						return err
					}
				default:
					if value2, err3 := mrs.GetString(mp.ctx, r, i); err3 != nil {
						return err3
					} else {
						err = AppendStringLenEnc(mp, value2)
						if err != nil {
							return err
						}
					}
				}
			}
		case defines.MYSQL_TYPE_DATE:
			if value, err2 := mrs.GetValue(mp.ctx, r, i); err2 != nil {
				return err2
			} else {
				if d, ok := value.(types.Date); ok {
					// Normal case: value is Date, format as DATE (use binary encoding for efficiency)
					var date types.Date = d
					mp.dateEncBuffer = date.ToBytes(mp.dateEncBuffer[:0])
					err = mp.appendCountOfBytesLenEnc(mp.dateEncBuffer[:types.DateToBytesLength])
					if err != nil {
						return err
					}
				} else {
					return moerr.NewInternalErrorf(mp.ctx, "unsupported type %T for MYSQL_TYPE_DATE", value)
				}
			}
		case defines.MYSQL_TYPE_DATETIME:
			// Get scale from column metadata and format with correct scale
			scale := int32(mysqlColumn.Decimal())
			if val, err2 := mrs.GetValue(mp.ctx, r, i); err2 != nil {
				return err2
			} else if val != nil {
				if dt, ok := val.(types.Datetime); ok {
					valueStr := dt.String2(scale)
					err = AppendStringLenEnc(mp, valueStr)
					if err != nil {
						return err
					}
				} else {
					// Fallback to GetString if type assertion fails
					value, err3 := mrs.GetString(mp.ctx, r, i)
					if err3 != nil {
						return err3
					}
					err = AppendStringLenEnc(mp, value)
					if err != nil {
						return err
					}
				}
			} else {
				// Fallback to GetString if value is nil
				value, err2 := mrs.GetString(mp.ctx, r, i)
				if err2 != nil {
					return err2
				}
				err = AppendStringLenEnc(mp, value)
				if err != nil {
					return err
				}
			}
		case defines.MYSQL_TYPE_TIME:
			// Get scale from column metadata and format with correct scale
			scale := int32(mysqlColumn.Decimal())
			if val, err2 := mrs.GetValue(mp.ctx, r, i); err2 != nil {
				return err2
			} else if t, ok := val.(types.Time); ok {
				value := t.String2(scale)
				err = AppendStringLenEnc(mp, value)
				if err != nil {
					return err
				}
			} else {
				// Fallback to GetString if type assertion fails
				value, err2 := mrs.GetString(mp.ctx, r, i)
				if err2 != nil {
					return err2
				}
				err = AppendStringLenEnc(mp, value)
				if err != nil {
					return err
				}
			}
		case defines.MYSQL_TYPE_TIMESTAMP:
			// Get scale from column metadata and use session timezone
			scale := int32(mysqlColumn.Decimal())
			if val, err2 := mrs.GetValue(mp.ctx, r, i); err2 != nil {
				return err2
			} else if ts, ok := val.(types.Timestamp); ok {
				// Use session timezone instead of UTC from GetString
				value := ts.String2(mp.ses.GetTimeZone(), scale)
				err = AppendStringLenEnc(mp, value)
				if err != nil {
					return err
				}
			} else if dt, ok := val.(types.Datetime); ok {
				valueStr := dt.String2(scale)
				err = AppendStringLenEnc(mp, valueStr)
				if err != nil {
					return err
				}
			} else {
				// Fallback to GetString if type assertion fails
				value, err2 := mrs.GetString(mp.ctx, r, i)
				if err2 != nil {
					return err2
				}
				err = AppendStringLenEnc(mp, value)
				if err != nil {
					return err
				}
			}
		case defines.MYSQL_TYPE_ENUM:
			if value, err2 := mrs.GetString(mp.ctx, r, i); err2 != nil {
				return err2
			} else {
				err = mp.appendStringLenEnc(value)
				if err != nil {
					return err
				}
			}
		default:
			return moerr.NewInternalErrorf(mp.ctx, "unsupported column type %d ", mysqlColumn.ColumnType())
		}
	}
	err = mp.finishedPacket()
	if err != nil {
		return err
	}
	return nil
}

// the server convert every row of the result set into the format that mysql protocol needs
func (mp *MysqlProtocolImpl) appendResultSetBinaryRow2(mrs *MysqlResultSet, colSlices *ColumnSlices, rowIdx uint64) error {
	err := mp.beginPacket()
	if err != nil {
		return err
	}
	err = mp.append(defines.OKHeader) // append OkHeader
	if err != nil {
		return err
	}
	columnsLength := mrs.GetColumnCount()
	// get null buffer
	err = mp.appendNullBitMap2(mrs, colSlices, columnsLength, rowIdx)
	if err != nil {
		return err
	}

	for i := uint64(0); i < columnsLength; i++ {
		if colSlices.IsNull(int(rowIdx), int(i)) {
			continue
		}

		column, err := mrs.GetColumn(mp.ctx, uint64(i))
		if err != nil {
			return err
		}
		mysqlColumn, ok := column.(*MysqlColumn)
		if !ok {
			return moerr.NewInternalError(mp.ctx, "sendColumn need MysqlColumn")
		}

		switch mysqlColumn.ColumnType() {
		case defines.MYSQL_TYPE_BOOL:
			b, err := GetBool(colSlices, rowIdx, i)
			if err != nil {
				return err
			}
			value := uint8(0)
			if b {
				value = 1
			}
			err = mp.appendUint8(value)
			if err != nil {
				return err
			}
		case defines.MYSQL_TYPE_BIT:
			value, err := GetUint64(colSlices, rowIdx, i)
			if err != nil {
				return err
			}
			bitLength := mysqlColumn.ColumnImpl.Length()
			byteLength := (bitLength + 7) / 8
			b := types.EncodeUint64(&value)[:byteLength]
			slices.Reverse(b) //nolint:govet // inline: cannot inline generic slices.Reverse (type-param inference unsupported)
			err = AppendCountOfBytesLenEnc(mp, b)
			if err != nil {
				return err
			}
		case defines.MYSQL_TYPE_TINY:
			value, err := GetInt64(colSlices, rowIdx, i)
			if err != nil {
				return err
			}
			err = mp.appendUint8(uint8(value))
			if err != nil {
				return err
			}
		case defines.MYSQL_TYPE_SHORT, defines.MYSQL_TYPE_YEAR:
			value, err := GetInt64(colSlices, rowIdx, i)
			if err != nil {
				return err
			}
			err = mp.appendUint16(uint16(value))
			if err != nil {
				return err
			}
		case defines.MYSQL_TYPE_INT24, defines.MYSQL_TYPE_LONG:
			value, err := GetInt64(colSlices, rowIdx, i)
			if err != nil {
				return err
			}
			err = mp.appendUint32(uint32(value))
			if err != nil {
				return err
			}
		case defines.MYSQL_TYPE_LONGLONG:
			value, err := GetUint64(colSlices, rowIdx, i)
			if err != nil {
				return err
			}
			err = mp.appendUint64(value)
			if err != nil {
				return err
			}
		case defines.MYSQL_TYPE_FLOAT:
			value, err := GetFloat32(colSlices, rowIdx, i)
			if err != nil {
				return err
			}
			err = mp.appendUint32(math.Float32bits(value))
			if err != nil {
				return err
			}
		case defines.MYSQL_TYPE_DOUBLE:
			value, err := GetFloat64(colSlices, rowIdx, i)
			if err != nil {
				return err
			}
			err = mp.appendUint64(math.Float64bits(value))
			if err != nil {
				return err
			}
		// Preserve raw bytes for legacy binary vectors described as
		// MYSQL_TYPE_VARCHAR.
		case defines.MYSQL_TYPE_VARCHAR:
			typ := colSlices.GetType(i)
			switch typ.Oid {
			case types.T_binary, types.T_varbinary:
				value, err := GetBytesBased(colSlices, rowIdx, i)
				if err != nil {
					return err
				}
				err = AppendCountOfBytesLenEnc(mp, value)
				if err != nil {
					return err
				}
			default:
				value, err := GetStringBased(colSlices, rowIdx, i)
				if err != nil {
					return err
				}
				err = AppendStringLenEnc(mp, value)
				if err != nil {
					return err
				}
			}
		case defines.MYSQL_TYPE_VAR_STRING:
			typ := colSlices.GetType(i)
			switch typ.Oid {
			case types.T_datetime:
				value, err := GetDatetime(colSlices, rowIdx, i)
				if err != nil {
					return err
				}
				err = AppendStringLenEnc(mp, value)
				if err != nil {
					return err
				}
			case types.T_uuid:
				value, err := GetUUID(colSlices, rowIdx, i)
				if err != nil {
					return err
				}
				err = AppendStringLenEnc(mp, value)
				if err != nil {
					return err
				}
			default:
				value, err := GetBytesBased(colSlices, rowIdx, i)
				if err != nil {
					return err
				}
				err = AppendCountOfBytesLenEnc(mp, value)
				if err != nil {
					return err
				}
			}
		case defines.MYSQL_TYPE_STRING, defines.MYSQL_TYPE_BLOB, defines.MYSQL_TYPE_TINY_BLOB, defines.MYSQL_TYPE_MEDIUM_BLOB, defines.MYSQL_TYPE_LONG_BLOB,
			defines.MYSQL_TYPE_TEXT, defines.MYSQL_TYPE_GEOMETRY:
			value, err := GetBytesBased(colSlices, rowIdx, i)
			if err != nil {
				return err
			}
			err = AppendCountOfBytesLenEnc(mp, value)
			if err != nil {
				return err
			}
		case defines.MYSQL_TYPE_JSON, defines.MYSQL_TYPE_ENUM:
			value, err := GetStringBased(colSlices, rowIdx, i)
			if err != nil {
				return err
			}
			err = AppendStringLenEnc(mp, value)
			if err != nil {
				return err
			}
		// TODO: some type, we use string now. someday need fix it
		case defines.MYSQL_TYPE_DECIMAL:
			err = mp.appendDecimalLenEnc(colSlices, rowIdx, i, mysqlColumn.zerofillPadDigitsForRender())
			if err != nil {
				return err
			}
		case defines.MYSQL_TYPE_UUID:
			value, err := GetUUID(colSlices, rowIdx, i)
			if err != nil {
				return err
			}
			err = AppendStringLenEnc(mp, value)
			if err != nil {
				return err
			}
		case defines.MYSQL_TYPE_DATE:
			value, err := GetDate(colSlices, rowIdx, i)
			if err != nil {
				return err
			}
			err = mp.appendDate(value)
			if err != nil {
				return err
			}
		case defines.MYSQL_TYPE_TIME:
			var t types.Time
			var err error
			value, err := GetTime(colSlices, rowIdx, i)
			if err != nil {
				return err
			}
			idx := strings.Index(value, ".")
			if idx == -1 {
				t, err = types.ParseTime(value, 0)
				if err != nil {
					return err
				}
			} else {
				t, err = types.ParseTime(value, int32(len(value)-idx-1))
				if err != nil {
					return err
				}
			}
			err = mp.appendTime(t)
			if err != nil {
				return err
			}
		case defines.MYSQL_TYPE_DATETIME, defines.MYSQL_TYPE_TIMESTAMP:
			// Use vector's actual type to encode, not MySQL column type
			typ := colSlices.GetType(i)
			if typ.Oid == types.T_date {
				date, err2 := GetDate(colSlices, rowIdx, i)
				if err2 != nil {
					return err2
				}
				err = mp.appendDate(date)
				if err != nil {
					return err
				}
			} else if typ.Oid == types.T_timestamp {
				value, err2 := GetTimestamp(colSlices, rowIdx, i, mp.ses.GetTimeZone())
				if err2 != nil {
					return err2
				}
				var dt types.Datetime
				idx := strings.Index(value, ".")
				if idx == -1 {
					dt, err = types.ParseDatetime(value, 0)
				} else {
					dt, err = types.ParseDatetime(value, int32(len(value)-idx-1))
				}
				if err != nil {
					return err
				}
				err = mp.appendDatetime(dt)
				if err != nil {
					return err
				}
			} else {
				// T_datetime
				value, err2 := GetDatetime(colSlices, rowIdx, i)
				if err2 != nil {
					return err2
				}
				var dt types.Datetime
				idx := strings.Index(value, ".")
				if idx == -1 {
					dt, err = types.ParseDatetime(value, 0)
				} else {
					dt, err = types.ParseDatetime(value, int32(len(value)-idx-1))
				}
				if err != nil {
					return err
				}
				err = mp.appendDatetime(dt)
				if err != nil {
					return err
				}
			}
		default:
			return moerr.NewInternalError(mp.ctx, "type is not supported in binary text result row")
		}
	}

	err = mp.finishedPacket()
	if err != nil {
		return err
	}
	return nil
}

// the server convert every row of the result set into the format that mysql protocol needs
func (mp *MysqlProtocolImpl) appendResultSetTextRow2(mrs *MysqlResultSet, colSlices *ColumnSlices, r uint64) error {
	err := mp.beginPacket()
	if err != nil {
		return err
	}
	for i := uint64(0); i < mrs.GetColumnCount(); i++ {
		column, err := mrs.GetColumn(mp.ctx, i)
		if err != nil {
			return err
		}
		mysqlColumn, ok := column.(*MysqlColumn)
		if !ok {
			return moerr.NewInternalError(mp.ctx, "sendColumn need MysqlColumn")
		}

		if IsNull(colSlices, int(r), int(i)) {
			//NULL is sent as 0xfb
			err = mp.appendUint8(0xFB)
			if err != nil {
				return err
			}
			continue
		}

		switch mysqlColumn.ColumnType() {
		case defines.MYSQL_TYPE_BOOL:
			b, err := GetBool(colSlices, r, i)
			if err != nil {
				return err
			}
			value := int64(0)
			if b {
				value = 1
			}
			err = mp.appendStringLenEncOfInt64(value)
			if err != nil {
				return err
			}
		case defines.MYSQL_TYPE_BIT:
			value, err := GetUint64(colSlices, r, i)
			if err != nil {
				return err
			}
			bitLength := mysqlColumn.ColumnImpl.Length()
			byteLength := (bitLength + 7) / 8
			b := types.EncodeUint64(&value)[:byteLength]
			slices.Reverse(b) //nolint:govet // inline: cannot inline generic call (type-param inference unsupported)
			err = AppendCountOfBytesLenEnc(mp, b)
			if err != nil {
				return err
			}
		case defines.MYSQL_TYPE_DECIMAL:
			err = mp.appendDecimalLenEnc(colSlices, r, i, mysqlColumn.zerofillPadDigitsForRender())
			if err != nil {
				return err
			}
		case defines.MYSQL_TYPE_UUID:
			value, err := GetUUID(colSlices, r, i)
			if err != nil {
				return err
			}
			err = AppendStringLenEnc(mp, value)
			if err != nil {
				return err
			}
		case defines.MYSQL_TYPE_TINY, defines.MYSQL_TYPE_SHORT, defines.MYSQL_TYPE_INT24, defines.MYSQL_TYPE_LONG, defines.MYSQL_TYPE_YEAR:
			value, err := GetInt64(colSlices, r, i)
			if err != nil {
				return err
			}
			if mysqlColumn.ColumnType() == defines.MYSQL_TYPE_YEAR {
				if value == 0 {
					err = AppendStringLenEnc(mp, "0000")
					if err != nil {
						return err
					}
				} else {
					err = mp.appendStringLenEncOfInt64(value)
					if err != nil {
						return err
					}
				}
			} else {
				err = mp.appendStringLenEncOfInt64(value)
				if err != nil {
					return err
				}
			}
		case defines.MYSQL_TYPE_FLOAT:
			value, err := GetFloat32(colSlices, r, i)
			if err != nil {
				return err
			}
			err = mp.appendStringLenEncOfFloat64(float64(value), 32)
			if err != nil {
				return err
			}
		case defines.MYSQL_TYPE_DOUBLE:
			value, err := GetFloat64(colSlices, r, i)
			if err != nil {
				return err
			}
			err = mp.appendStringLenEncOfFloat64(value, 64)
			if err != nil {
				return err
			}
		case defines.MYSQL_TYPE_LONGLONG:
			if uint32(mysqlColumn.Flag())&defines.UNSIGNED_FLAG != 0 {
				value, err := GetUint64(colSlices, r, i)
				if err != nil {
					return err
				}
				err = mp.appendStringLenEncOfUint64(value)
				if err != nil {
					return err
				}
			} else {
				value, err := GetInt64(colSlices, r, i)
				if err != nil {
					return err
				}
				err = mp.appendStringLenEncOfInt64(value)
				if err != nil {
					return err
				}
			}
		// Preserve raw bytes for legacy binary vectors described as
		// MYSQL_TYPE_VARCHAR.
		case defines.MYSQL_TYPE_VARCHAR:
			typ := colSlices.GetType(i)
			switch typ.Oid {
			case types.T_binary, types.T_varbinary:
				value, err := GetBytesBased(colSlices, r, i)
				if err != nil {
					return err
				}
				err = AppendCountOfBytesLenEnc(mp, value)
				if err != nil {
					return err
				}
			default:
				value, err := GetStringBased(colSlices, r, i)
				if err != nil {
					return err
				}
				err = AppendStringLenEnc(mp, value)
				if err != nil {
					return err
				}
			}
		case defines.MYSQL_TYPE_VAR_STRING:
			typ := colSlices.GetType(i)
			switch typ.Oid {
			case types.T_datetime:
				value, err := GetDatetime(colSlices, r, i)
				if err != nil {
					return err
				}
				err = AppendStringLenEnc(mp, value)
				if err != nil {
					return err
				}
			case types.T_uuid:
				value, err := GetUUID(colSlices, r, i)
				if err != nil {
					return err
				}
				err = AppendStringLenEnc(mp, value)
				if err != nil {
					return err
				}
			default:
				value, err := GetBytesBased(colSlices, r, i)
				if err != nil {
					return err
				}
				err = AppendCountOfBytesLenEnc(mp, value)
				if err != nil {
					return err
				}
			}
		case defines.MYSQL_TYPE_STRING, defines.MYSQL_TYPE_BLOB, defines.MYSQL_TYPE_TINY_BLOB, defines.MYSQL_TYPE_MEDIUM_BLOB, defines.MYSQL_TYPE_LONG_BLOB,
			defines.MYSQL_TYPE_TEXT, defines.MYSQL_TYPE_GEOMETRY:
			value, err := GetBytesBased(colSlices, r, i)
			if err != nil {
				return err
			}
			err = AppendCountOfBytesLenEnc(mp, value)
			if err != nil {
				return err
			}
		case defines.MYSQL_TYPE_DATE:
			// Check vector type - it might be DATETIME even if MySQL column type is DATE
			typ := colSlices.GetType(i)
			vec := colSlices.GetVector(i)
			actualType := vec.GetType().Oid
			var err error

			// Fix: When actual vector type is DATETIME, format as DATETIME string (not DATE)
			// This handles TIMESTAMPADD with DATE input + time unit (HOUR/MINUTE/SECOND/MICROSECOND)
			// MySQL behavior: DATE input + time unit → DATETIME output
			if actualType == types.T_datetime {
				// Actual vector type is DATETIME, format as DATETIME string
				dtStr, err2 := GetDatetime(colSlices, r, i)
				if err2 != nil {
					return err2
				}
				// Format as DATETIME string (not DATE)
				err = AppendStringLenEnc(mp, dtStr)
				if err != nil {
					return err
				}
			} else if typ.Oid == types.T_date {
				// Normal case: type is T_date and actual vector type is also T_date
				date, err2 := GetDate(colSlices, r, i)
				if err2 != nil {
					return err2
				}
				mp.dateEncBuffer = date.ToBytes(mp.dateEncBuffer[:0])
				err = mp.appendCountOfBytesLenEnc(mp.dateEncBuffer[:types.DateToBytesLength])
				if err != nil {
					return err
				}
			} else {
				return moerr.NewInternalErrorf(mp.ctx, "unsupported type %s for MYSQL_TYPE_DATE", typ.Oid)
			}
		case defines.MYSQL_TYPE_DATETIME:
			// Use vector's actual type to format, not MySQL column type
			typ := colSlices.GetType(i)
			var value string
			var err error
			if typ.Oid == types.T_date {
				date, err2 := GetDate(colSlices, r, i)
				if err2 != nil {
					return err2
				}
				value = formatDateForMySQL(date)
			} else {
				value, err = GetDatetime(colSlices, r, i)
				if err != nil {
					return err
				}
			}
			err = AppendStringLenEnc(mp, value)
			if err != nil {
				return err
			}
		case defines.MYSQL_TYPE_TIME:
			value, err := GetTime(colSlices, r, i)
			if err != nil {
				return err
			}
			err = AppendStringLenEnc(mp, value)
			if err != nil {
				return err
			}
		case defines.MYSQL_TYPE_TIMESTAMP:
			// Use vector's actual type to format, not MySQL column type
			typ := colSlices.GetType(i)
			switch typ.Oid {
			case types.T_timestamp:
				value, err2 := GetTimestamp(colSlices, r, i, mp.ses.GetTimeZone())
				if err2 != nil {
					return err2
				}
				err = AppendStringLenEnc(mp, value)
				if err != nil {
					return err
				}
			case types.T_datetime:
				value, err2 := GetDatetime(colSlices, r, i)
				if err2 != nil {
					return err2
				}
				err = AppendStringLenEnc(mp, value)
				if err != nil {
					return err
				}
			default:
				return moerr.NewInternalErrorf(mp.ctx, "unsupported type %s for MYSQL_TYPE_TIMESTAMP", typ.Oid)
			}
		case defines.MYSQL_TYPE_ENUM, defines.MYSQL_TYPE_JSON:
			value, err := GetStringBased(colSlices, r, i)
			if err != nil {
				return err
			}
			err = AppendStringLenEnc(mp, value)
			if err != nil {
				return err
			}
		default:
			return moerr.NewInternalErrorf(mp.ctx, "unsupported column type %d ", mysqlColumn.ColumnType())
		}
	}
	err = mp.finishedPacket()
	if err != nil {
		return err
	}
	return nil
}

// the server send group row of the result set as an independent packet
// thread safe
func (mp *MysqlProtocolImpl) SendResultSetTextBatchRow(mrs *MysqlResultSet, cnt uint64) error {
	if cnt == 0 {
		return nil
	}

	mp.m.Lock()
	defer mp.m.Unlock()
	var err error = nil

	for i := uint64(0); i < cnt; i++ {
		if err = mp.sendResultSetTextRow(mrs, i); err != nil {
			return err
		}
	}
	return err
}

func (mp *MysqlProtocolImpl) WriteResultSetRow(mrs *MysqlResultSet, cnt uint64) error {
	if cnt == 0 {
		return nil
	}

	cmd := mp.GetSession().GetCmd()
	mp.m.Lock()
	defer mp.m.Unlock()
	var err error = nil

	// XXX now we known COM_QUERY will use textRow, COM_STMT_EXECUTE use binaryRow
	useBinaryRow := cmd == COM_STMT_EXECUTE || cmd == COM_STMT_FETCH

	//make rows into the batch
	for i := uint64(0); i < cnt; i++ {
		//begin1 := time.Now()
		if useBinaryRow {
			err = mp.appendResultSetBinaryRow(mrs, i)
		} else {
			err = mp.appendResultSetTextRow(mrs, i)
		}
		if err != nil {
			//ERR_Packet in case of error
			err1 := mp.sendErrPacket(moerr.ER_UNKNOWN_ERROR, DefaultMySQLState, err.Error())
			if err1 != nil {
				return err1
			}
			return err
		}
	}

	return err
}

func (mp *MysqlProtocolImpl) WriteResultSetRow2(mrs *MysqlResultSet, colSlices *ColumnSlices, cnt uint64) error {
	return mp.writeResultSetRow2(mrs, colSlices, cnt, nil)
}

func (mp *MysqlProtocolImpl) writeResultSetRow2(
	mrs *MysqlResultSet,
	colSlices *ColumnSlices,
	cnt uint64,
	counter *perfcounter.CounterSet,
) error {
	if cnt == 0 {
		return nil
	}

	cmd := mp.GetSession().GetCmd()
	mp.m.Lock()
	defer mp.m.Unlock()
	var err error = nil

	// XXX now we known COM_QUERY will use textRow, COM_STMT_EXECUTE use binaryRow
	useBinaryRow := cmd == COM_STMT_EXECUTE || cmd == COM_STMT_FETCH

	writeRows := func() error {
		//make rows into the batch
		for i := uint64(0); i < cnt; i++ {
			//begin1 := time.Now()
			if useBinaryRow {
				err = mp.appendResultSetBinaryRow2(mrs, colSlices, i)
			} else {
				err = mp.appendResultSetTextRow2(mrs, colSlices, i)
			}
			if err != nil {
				// The statement handler writes the terminal error response.
				return err
			}
		}
		return nil
	}
	if counter != nil {
		return mp.tcpConn.withOutputCounter(counter, writeRows)
	}
	return writeRows()
}

func (mp *MysqlProtocolImpl) WriteColumnDefBytes(payload []byte) error {
	return mp.appendPacket(payload)
}

func (mp *MysqlProtocolImpl) UseConn(conn net.Conn) {
	mp.tcpConn.UseConn(conn)
}

func (mp *MysqlProtocolImpl) setResponseOutputWaitTracker(tracker *responseOutputWaitTracker) {
	mp.tcpConn.setResponseOutputWaitTracker(tracker)
}

func (mp *MysqlProtocolImpl) beginPacket() error {
	err := mp.tcpConn.BeginPacket()
	return err
}

func (mp *MysqlProtocolImpl) finishedPacket() error {
	err := mp.tcpConn.FinishedPacket()
	return err
}

func (mp *MysqlProtocolImpl) appendPacket(payload []byte) error {
	err := mp.beginPacket()
	if err != nil {
		return err
	}

	err = mp.append(payload...)
	if err != nil {
		return err
	}

	err = mp.finishedPacket()
	if err != nil {
		return err
	}
	return nil
}

func (mp *MysqlProtocolImpl) append(elems ...byte) error {
	err := mp.tcpConn.Append(elems...)
	return err
}

func (mp *MysqlProtocolImpl) flush() error {
	err := mp.tcpConn.Flush()
	return err
}

func (mp *MysqlProtocolImpl) appendDatetime(dt types.Datetime) error {
	if dt == types.ZeroDatetime {
		return mp.append(0)
	}
	if dt.MicroSec() != 0 {
		err := mp.append(11)
		if err != nil {
			return err
		}
		err = mp.appendUint16(uint16(dt.Year()))
		if err != nil {
			return err
		}
		err = mp.append(dt.Month(), dt.Day(), byte(dt.Hour()), byte(dt.Minute()), byte(dt.Sec()))
		if err != nil {
			return err
		}
		err = mp.appendUint32(uint32(dt.MicroSec()))
		if err != nil {
			return err
		}
	} else if dt.Hour() != 0 || dt.Minute() != 0 || dt.Sec() != 0 {
		err := mp.append(7)
		if err != nil {
			return err
		}
		err = mp.appendUint16(uint16(dt.Year()))
		if err != nil {
			return err
		}
		err = mp.append(dt.Month(), dt.Day(), byte(dt.Hour()), byte(dt.Minute()), byte(dt.Sec()))
		if err != nil {
			return err
		}
	} else {
		err := mp.append(4)
		if err != nil {
			return err
		}
		err = mp.appendUint16(uint16(dt.Year()))
		if err != nil {
			return err
		}
		err = mp.append(dt.Month(), dt.Day())
		if err != nil {
			return err
		}
	}
	return nil
}

func (mp *MysqlProtocolImpl) appendTime(t types.Time) error {
	if int64(t) == 0 {
		err := mp.append(0)
		if err != nil {
			return err
		}
	} else {
		hour, minute, sec, msec, isNeg := t.ClockFormat()
		day := uint32(hour / 24)
		hour = hour % 24
		if msec != 0 {
			err := mp.append(12)
			if err != nil {
				return err
			}
			if isNeg {
				err = mp.append(1)
				if err != nil {
					return err
				}
			} else {
				err = mp.append(0)
				if err != nil {
					return err
				}
			}
			err = mp.appendUint32(day)
			if err != nil {
				return err
			}
			err = mp.append(uint8(hour), minute, sec)
			if err != nil {
				return err
			}
			err = mp.appendUint32(uint32(msec))
			if err != nil {
				return err
			}
		} else {
			err := mp.append(8)
			if err != nil {
				return err
			}
			if isNeg {
				err = mp.append(1)
				if err != nil {
					return err
				}
			} else {
				err = mp.append(0)
				if err != nil {
					return err
				}
			}
			err = mp.appendUint32(day)
			if err != nil {
				return err
			}
			err = mp.append(uint8(hour), minute, sec)
			if err != nil {
				return err
			}
		}
	}
	return nil
}

func (mp *MysqlProtocolImpl) appendDate(value types.Date) error {
	if value == types.ZeroDate {
		err := mp.append(0)
		if err != nil {
			return err
		}
	} else {
		err := mp.append(4)
		if err != nil {
			return err
		}
		err = mp.appendUint16(value.Year())
		if err != nil {
			return err
		}
		err = mp.append(value.Month(), value.Day())
		if err != nil {
			return err
		}
	}
	return nil
}

// the server send every row of the result set as an independent packet
// thread safe
func (mp *MysqlProtocolImpl) SendResultSetTextRow(mrs *MysqlResultSet, r uint64) error {
	mp.m.Lock()
	defer mp.m.Unlock()

	return mp.sendResultSetTextRow(mrs, r)
}

// the server send every row of the result set as an independent packet
func (mp *MysqlProtocolImpl) sendResultSetTextRow(mrs *MysqlResultSet, r uint64) error {
	var err error
	if err = mp.appendResultSetTextRow(mrs, r); err != nil {
		//ERR_Packet in case of error
		err1 := mp.sendErrPacket(moerr.ER_UNKNOWN_ERROR, DefaultMySQLState, err.Error())
		if err1 != nil {
			return err1
		}
		return err
	}
	return nil
}

func (mp *MysqlProtocolImpl) sendResultSetBinaryRow(mrs *MysqlResultSet, r uint64) error {
	if err := mp.appendResultSetBinaryRow(mrs, r); err != nil {
		if err1 := mp.sendErrPacket(moerr.ER_UNKNOWN_ERROR, DefaultMySQLState, err.Error()); err1 != nil {
			return err1
		}
		return err
	}
	return nil
}

// the server send the result set of execution the client
// the routine follows the article: https://dev.mysql.com/doc/internals/en/com-query-response.html
func (mp *MysqlProtocolImpl) sendResultSet(ctx context.Context, set ResultSet, cmd int, warnings, status uint16) error {
	mysqlRS, ok := set.(*MysqlResultSet)
	if !ok {
		return moerr.NewInternalError(ctx, "sendResultSet need MysqlResultSet")
	}

	//A packet containing a Protocol::LengthEncodedInteger column_count
	err := mp.SendColumnCountPacket(mysqlRS.GetColumnCount())
	if err != nil {
		return err
	}

	if err = mp.sendColumns(ctx, mysqlRS, cmd, warnings, status); err != nil {
		return err
	}

	// COM_QUERY returns text rows, while COM_STMT_EXECUTE returns binary rows.
	// Metadata and row encoding must describe the same command response.
	if CommandType(cmd) == COM_STMT_EXECUTE || CommandType(cmd) == COM_STMT_FETCH {
		for i := uint64(0); i < mysqlRS.GetRowCount(); i++ {
			if err = mp.sendResultSetBinaryRow(mysqlRS, i); err != nil {
				return err
			}
		}
	} else {
		for i := uint64(0); i < mysqlRS.GetRowCount(); i++ {
			if err = mp.sendResultSetTextRow(mysqlRS, i); err != nil {
				return err
			}
		}
	}

	//If the CLIENT_DEPRECATE_EOF client capabilities flag is set, OK_Packet; else EOF_Packet.
	if mp.capability&CLIENT_DEPRECATE_EOF != 0 {
		err := mp.sendOKPacketWithEof(0, 0, extendStatus(status), 0, "")
		if err != nil {
			return err
		}
	} else {
		err := mp.sendEOFPacket(warnings, extendStatus(status))
		if err != nil {
			return err
		}
	}

	return nil
}

// the server sends the payload to the client
func (mp *MysqlProtocolImpl) writePackets(payload []byte) error {
	err := mp.tcpConn.Write(payload)
	if err != nil {
		return err
	}
	return nil
}

// MakeHandshakePayload exposes (*MysqlProtocolImpl).makeHandshakeV10Payload() function.
func (mp *MysqlProtocolImpl) MakeHandshakePayload() ([]byte, error) {
	return mp.makeHandshakeV10Payload()
}

// WritePacket exposes (*MysqlProtocolImpl).writePackets() function.
func (mp *MysqlProtocolImpl) WritePacket(payload []byte) error {
	return mp.writePackets(payload)
}

// MakeOKPayload exposes (*MysqlProtocolImpl).makeOKPayload() function.
func (mp *MysqlProtocolImpl) MakeOKPayload(affectedRows, lastInsertId uint64, statusFlags, warnings uint16, message string) []byte {
	return mp.makeOKPayload(affectedRows, lastInsertId, mp.responseStatus(statusFlags), warnings, message)
}

// MakeErrPayload exposes (*MysqlProtocolImpl).makeErrPayload() function.
func (mp *MysqlProtocolImpl) MakeErrPayload(errCode uint16, sqlState, errorMessage string) []byte {
	return mp.makeErrPayload(errCode, sqlState, errorMessage)
}

// MakeEOFPayload exposes (*MysqlProtocolImpl).makeEOFPayload() function.
func (mp *MysqlProtocolImpl) MakeEOFPayload(warnings, status uint16) []byte {
	return mp.makeEOFPayload(warnings, mp.responseStatus(status))
}

// receiveExtraInfo tries to receive salt and labels read from proxy module.
func (mp *MysqlProtocolImpl) receiveExtraInfo(rs *Conn) error {
	// Direct clients wait for our greeting. Only probe for the first byte.
	reader := bufio.NewReader(rs.RawConn())
	if err := rs.RawConn().SetReadDeadline(time.Now().Add(defaultSaltReadTimeout)); err != nil {
		mp.ses.Debugf(mp.ctx, "failed to set deadline for salt updating: %v", err)
		return err
	}
	defer func() {
		if err := rs.RawConn().SetReadDeadline(time.Time{}); err != nil {
			mp.ses.Debugf(mp.ctx, "failed to clear deadline for salt updating: %v", err)
		}
	}()
	if _, err := reader.Peek(1); err != nil {
		if err, ok := err.(net.Error); ok && err.Timeout() {
			mp.ses.Debug(mp.ctx, "cannot get salt, maybe not use proxy",
				zap.Error(err))
			return nil
		}
		return err
	}
	// A fragmented proxy frame must not fall back to a greeting with the
	// CN-local ID. Bound the whole remaining frame, not each read.
	if err := rs.RawConn().SetReadDeadline(time.Now().Add(time.Second)); err != nil {
		return err
	}
	var i proxy.ExtraInfo
	if err := i.Decode(reader); err != nil {
		mp.ses.Error(mp.ctx, "failed to get extra info", zap.Error(err))
		return err
	}
	if len(i.Salt) != 20 {
		mp.ses.Error(mp.ctx, "invalid proxy salt length", zap.Int("length", len(i.Salt)))
		return moerr.NewInternalErrorNoCtx("invalid proxy salt length")
	}

	// must from proxy if extraInfo is received
	mp.GetSession().fromProxy = true
	mp.SetSalt(i.Salt)
	mp.connectionID = i.ConnectionID
	ses := mp.GetSession()
	ses.requestLabel = i.Label
	if i.InternalConn {
		ses.connType = ConnTypeInternal
	} else {
		ses.connType = ConnTypeExternal
	}
	ses.clientAddr = i.ClientAddr
	ses.proxyAddr = mp.Peer()
	return nil
}

func generate_salt(n int) []byte {
	buf := make([]byte, n)
	r := rand.New(rand.NewSource(time.Now().UTC().UnixNano()))
	r.Read(buf)
	for i := 0; i < n; i++ {
		buf[i] &= 0x7f
		if buf[i] == 0 || buf[i] == '$' {
			buf[i]++
		}
	}
	return buf
}
func NewMysqlClientProtocol(sid string, connectionID uint32, tcp *Conn, maxBytesToFlush int, SV *config.FrontendParameters) *MysqlProtocolImpl {
	salt := generate_salt(20)
	mysql := &MysqlProtocolImpl{
		sid:              sid,
		io:               gIO,
		tcpConn:          tcp,
		salt:             salt,
		connectionID:     connectionID,
		charset:          "utf8mb4",
		capability:       DefaultCapability,
		strconvBuffer:    make([]byte, 0, 16*1024),
		lenEncBuffer:     make([]byte, 0, 10),
		binaryNullBuffer: make([]byte, 0, 512),
		dateEncBuffer:    make([]byte, 0, types.DateToBytesLength),
		SV:               SV,
	}

	if SV.EnableTls {
		mysql.capability = mysql.capability | CLIENT_SSL
	}

	return mysql
}

// HashSha1 is used to calcute a sha1 hash
// SHA1()
func HashSha1(toHash []byte) []byte {
	sha := sha1.New()
	_, err := sha.Write(toHash)
	if err != nil {
		logutil.Errorf("SHA1 failed.")
		return nil
	}
	return sha.Sum(nil)
}

// HashPassWord is uesed to hash password
// *SHA1(SHA1(password))
func HashPassWord(pwd string) string {
	if len(pwd) == 0 {
		return ""
	}
	hash1 := HashSha1([]byte(pwd))
	hash2 := HashSha1(hash1)

	return fmt.Sprintf("*%X", hash2)
}

func HashPassWordWithByte(pwd []byte) string {
	if len(pwd) == 0 {
		return ""
	}
	hash1 := HashSha1(pwd)
	hash2 := HashSha1(hash1)

	return fmt.Sprintf("*%X", hash2)
}

// GetPassWord is used to get hash byte password
// SHA1(SHA1(password))
func GetPassWord(pwd string) ([]byte, error) {
	pwdByte, err := hex.DecodeString(pwd[1:])
	if err != nil {
		logutil.Errorf("GetPassWord failed.")
	}
	return pwdByte, nil
}

// formatDateForMySQL formats a Date value for MySQL protocol, including the
// dedicated MySQL zero-date sentinel.
func formatDateForMySQL(d types.Date) string {
	if d == types.ZeroDate {
		return "0000-00-00"
	}
	return d.String()
}

func (mp *MysqlProtocolImpl) appendGeometryValue(mrs *MysqlResultSet, row, col uint64, typ types.Type) error {
	value, err := mrs.GetValue(mp.ctx, row, col)
	if err != nil {
		return err
	}
	var payload []byte
	switch v := value.(type) {
	case []byte:
		payload = v
	case string:
		payload = []byte(v)
	default:
		return moerr.NewInvalidInputNoCtx("invalid geometry result value")
	}
	wire, err := encodeMySQLGeometry(payload, typ)
	if err != nil {
		return err
	}
	return AppendCountOfBytesLenEnc(mp, wire)
}
