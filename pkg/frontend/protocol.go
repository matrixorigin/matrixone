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
	"errors"
	"fmt"

	"go.uber.org/zap"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
)

// Response Categories
const (
	// OkResponse OK message
	OkResponse = iota
	// ErrorResponse Error message
	ErrorResponse
	// EoFResponse EOF message
	EoFResponse
	// ResultResponse result message
	ResultResponse
	// LocalInfileRequest local infile message
	LocalInfileRequest
)

const (
	ConnectionInfoKey = "connection_info"
)

type Request struct {
	//the command type from the client
	cmd CommandType
	//the data from the client
	data interface{}
}

func (req *Request) GetData() interface{} {
	return req.data
}

func (req *Request) SetData(data interface{}) {
	req.data = data
}

func (req *Request) GetCmd() CommandType {
	return req.cmd
}

func (req *Request) SetCmd(cmd CommandType) {
	req.cmd = cmd
}

type Response struct {
	//the category of the response
	category int
	//the status of executing the peer request
	status uint16
	//the command type which generates the response
	cmd int
	//the data of the response
	data interface{}

	/*
		ok response
	*/
	affectedRows, lastInsertId uint64
	warnings                   uint16
	isIssue3482                bool
	releaseConnection          bool
	loadLocalFile              string
}

func NewResponse(category int, affectedRows, lastInsertId uint64, warnings, status uint16, cmd int, d interface{}) *Response {
	return &Response{
		category:     category,
		affectedRows: affectedRows,
		lastInsertId: lastInsertId,
		warnings:     warnings,
		status:       status,
		cmd:          cmd,
		data:         d,
	}
}

func NewGeneralErrorResponse(cmd CommandType, status uint16, err error) *Response {
	return NewResponse(ErrorResponse, 0, 0, 0, status, int(cmd), err)
}

func NewGeneralOkResponse(cmd CommandType, status uint16) *Response {
	return NewResponse(OkResponse, 0, 0, 0, status, int(cmd), nil)
}

func NewOkResponse(affectedRows, lastInsertId uint64, warnings, status uint16, cmd int, d interface{}) *Response {
	return NewResponse(OkResponse, affectedRows, lastInsertId, warnings, status, cmd, d)
}

func (resp *Response) GetData() interface{} {
	return resp.data
}

func (resp *Response) SetData(data interface{}) {
	resp.data = data
}

func (resp *Response) GetStatus() uint16 {
	return resp.status
}

func (resp *Response) SetStatus(status uint16) {
	resp.status = status
}

func (resp *Response) GetCategory() int {
	return resp.category
}

func (resp *Response) SetCategory(category int) {
	resp.category = category
}

func (mp *MysqlProtocolImpl) UpdateCtx(ctx context.Context) {
	mp.ctx = ctx
}

func (mp *MysqlProtocolImpl) setQuit(b bool) bool {
	return mp.quit.Swap(b)
}

func (mp *MysqlProtocolImpl) GetSequenceId() uint8 {
	return uint8(mp.sequenceId.Load())
}

func (mp *MysqlProtocolImpl) getDebugStringUnsafe() string {
	if mp.tcpConn != nil {
		return fmt.Sprintf("connectionId %d|%s", mp.connectionID, mp.tcpConn.RemoteAddress())
	}
	return ""
}

func (mp *MysqlProtocolImpl) GetDebugString() string {
	mp.m.Lock()
	defer mp.m.Unlock()
	return mp.getDebugStringUnsafe()
}

func (mp *MysqlProtocolImpl) GetSalt() []byte {
	mp.m.Lock()
	defer mp.m.Unlock()
	return mp.salt
}

// SetSalt updates the salt value. This happens with proxy mode enabled.
func (mp *MysqlProtocolImpl) SetSalt(s []byte) {
	mp.m.Lock()
	defer mp.m.Unlock()
	mp.salt = s
}

func (mp *MysqlProtocolImpl) IsEstablished() bool {
	return mp.established.Load()
}

func (mp *MysqlProtocolImpl) SetEstablished() {
	getLogger(mp.sid).Debug("SWITCH ESTABLISHED to true", zap.String(ConnectionInfoKey, mp.GetDebugString()))
	mp.established.Store(true)
}

func (mp *MysqlProtocolImpl) IsTlsEstablished() bool {
	return mp.tlsEstablished.Load()
}

func (mp *MysqlProtocolImpl) SetTlsEstablished() {
	getLogger(mp.sid).Debug("SWITCH TLS_ESTABLISHED to true", zap.String(ConnectionInfoKey, mp.GetDebugString()))
	mp.tlsEstablished.Store(true)
}

func (mp *MysqlProtocolImpl) ConnectionID() uint32 {
	return mp.connectionID
}

// Quit kill tcpConn still connected.
// before calling NewMysqlClientProtocol, tcpConn.Connected() must be true
// please check goetty/application.go::doStart() and goetty/application.go::NewIOSession(...) for details
func (mp *MysqlProtocolImpl) safeQuit() {
	//if it was quit, do nothing
	if mp.setQuit(true) {
		return
	}
	if mp.tcpConn != nil {
		_ = mp.tcpConn.closeConn()
	}
	//release salt
	if mp.salt != nil {
		mp.salt = nil
	}
}

func (mp *MysqlProtocolImpl) GetTcpConnection() *Conn {
	return mp.tcpConn
}

// Disconnect closes the underlying network connection to forcefully disconnect the client.
func (mp *MysqlProtocolImpl) Disconnect() error {
	if mp.tcpConn != nil {
		return mp.tcpConn.Disconnect()
	}
	return nil
}

func (mp *MysqlProtocolImpl) Peer() string {
	tcp := mp.GetTcpConnection()
	if tcp == nil {
		return ""
	}
	return tcp.RemoteAddress()
}

func snapshotServiceContext(ses *Session) context.Context {
	if ses == nil {
		return nil
	}
	rm := ses.getRoutineManager()
	if rm == nil {
		return nil
	}
	return rm.ctx
}

// queryErrorIdentity distinguishes cancellation fallout from an execution
// failure. errors.Is alone would hide a failure joined with cancellation;
// errors.As alone could select a converted cancellation before that failure.
func queryErrorIdentity(err error) (*moerr.Error, bool) {
	if err == nil {
		return nil, false
	}
	// Some execution errors expose their public moerr through As while Unwrap
	// retains a raw context cause. Keep that owner's identity unless its whole
	// subtree is cancellation fallout.
	var own *moerr.Error
	if custom, ok := err.(interface{ As(any) bool }); ok {
		if !custom.As(&own) || (own != nil && errors.Is(own, context.Canceled)) {
			own = nil
		}
	}
	if joined, ok := err.(interface{ Unwrap() []error }); ok {
		children := joined.Unwrap()
		onlyCanceled := len(children) > 0
		var first *moerr.Error
		for _, child := range children {
			identity, canceled := queryErrorIdentity(child)
			if first == nil {
				first = identity
			}
			onlyCanceled = onlyCanceled && canceled
		}
		if !onlyCanceled && own != nil {
			return own, false
		}
		return first, onlyCanceled
	}
	if wrapped, ok := err.(interface{ Unwrap() error }); ok {
		if child := wrapped.Unwrap(); child != nil {
			identity, canceled := queryErrorIdentity(child)
			if !canceled && own != nil {
				return own, false
			}
			return identity, canceled
		}
	}
	if errors.Is(err, context.Canceled) && !errors.Is(err, context.DeadlineExceeded) {
		return nil, true
	}
	var identity *moerr.Error
	errors.As(err, &identity)
	return identity, false
}

func (mp *MysqlProtocolImpl) sendErrorResponse(resp *Response) error {
	err := resp.data.(error)
	if err == nil {
		status := mp.responseStatus(uint16(resp.status))
		mp.m.Lock()
		defer mp.m.Unlock()
		return mp.sendOKPacket(0, 0, status, 0, "")
	}

	// Snapshot the session without holding the protocol lock while consulting
	// session state. Session.Close holds Session.mu while closing the protocol,
	// so nesting these locks in the opposite order can deadlock teardown.
	ses := mp.GetSession()
	serviceCtx := snapshotServiceContext(ses)
	var code uint16
	var sqlState, errMsg string
	if errors.Is(err, context.Canceled) && serviceCtx != nil && serviceCtx.Err() != nil {
		shutdown := moerr.MysqlErrorMsgRefer[moerr.ER_SERVER_SHUTDOWN]
		code = shutdown.ErrorCode
		sqlState = shutdown.SqlStates[0]
		errMsg = shutdown.ErrorMsgOrFormat
	} else {
		myerr, onlyCanceled := queryErrorIdentity(err)
		if onlyCanceled {
			myerr = moerr.ConvertGoError(context.Background(), err).(*moerr.Error)
		}
		if myerr != nil {
			if myerr.MySQLCode() != moerr.ER_UNKNOWN_ERROR {
				code = myerr.MySQLCode()
			} else {
				code = myerr.ErrorCode()
			}
			sqlState = myerr.SqlState()
			errMsg = err.Error()
		} else {
			code = moerr.ER_UNKNOWN_ERROR
			sqlState = DefaultMySQLState
			errMsg = fmt.Sprintf("%v", err)
		}
	}

	// Error diagnostics use Session.mu and therefore must be recorded before
	// taking the protocol lock used to serialize the packet.
	// Drivers can retry an unsupported native prepare as a text statement.
	// Keep the preceding diagnostics intact for that statement to inspect.
	if ses != nil && (resp.cmd != int(COM_STMT_PREPARE) || code != moerr.ER_UNSUPPORTED_PS) {
		ses.appendErrorDiagnostic(code, errMsg)
	}
	mp.m.Lock()
	defer mp.m.Unlock()
	return mp.sendErrPacketWithoutDiagnostic(code, sqlState, errMsg)
}

func (mp *MysqlProtocolImpl) SendResponse(ctx context.Context, resp *Response) error {
	if resp.category == ErrorResponse {
		return mp.sendErrorResponse(resp)
	}

	status := mp.responseStatus(uint16(resp.status))
	mp.m.Lock()
	defer mp.m.Unlock()
	switch resp.category {
	case OkResponse:
		if resp.releaseConnection && mp.tcpConn.bufferLength == 0 {
			// Input and output share the fixed buffer. RELEASE ends the read
			// loop, so discard any read-ahead before appending the final OK.
			mp.tcpConn.fixBuf.ResetIndices()
		}
		s, ok := resp.data.(string)
		if !ok {
			return mp.sendOKPacket(resp.affectedRows, resp.lastInsertId, status, resp.warnings, "")
		}
		return mp.sendOKPacket(resp.affectedRows, resp.lastInsertId, status, resp.warnings, s)
	case EoFResponse:
		return mp.sendEOFPacket(0, status)
	case ResultResponse:
		mer := resp.data.(*MysqlExecutionResult)
		if mer == nil {
			return mp.sendOKPacket(0, 0, status, 0, "")
		}
		if mer.Mrs() == nil {
			return mp.sendOKPacket(mer.AffectedRows(), mer.InsertID(), status, mer.Warnings(), "")
		}
		return mp.sendResultSet(ctx, mer.Mrs(), resp.cmd, mer.Warnings(), status)
	case LocalInfileRequest:
		s, _ := resp.data.(string)
		return mp.WriteLocalInfileRequest(s)
	default:
		return moerr.NewInternalErrorf(ctx, "unsupported response:%d ", resp.category)
	}
}
