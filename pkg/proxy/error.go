// Copyright 2021 - 2023 Matrix Origin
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
	"errors"
	"fmt"
	"io"
	"net"
	"syscall"
)

// errorCode indicates the errors.
type errorCode int

const (
	codeNone errorCode = iota
	codeAuthFailed
	codeClientDisconnect
	codeServerDisconnect
	codeServerUnavailable
)

func (c errorCode) String() string {
	switch c {
	case codeNone:
		return "None"
	case codeAuthFailed:
		return "Auth failed"
	case codeClientDisconnect:
		return "Client disconnect"
	case codeServerDisconnect:
		return "Server disconnect"
	case codeServerUnavailable:
		return "Server unavailable"
	}
	return ""
}

type errWithCode struct {
	code  errorCode
	cause error
}

var _ error = (*errWithCode)(nil)

func (e *errWithCode) Error() string {
	if e.code == 0 {
		return e.cause.Error()
	}
	return fmt.Sprintf("%s: %v", e.code, e.cause)
}

func (e *errWithCode) Unwrap() error {
	return e.cause
}

func withCode(err error, code errorCode) error {
	if err == nil {
		return nil
	}
	return &errWithCode{cause: err, code: code}
}

func getErrorCode(err error) errorCode {
	if e := (*errWithCode)(nil); errors.As(err, &e) {
		return e.code
	}
	return codeNone
}

func isEOFErr(err error) bool {
	if errors.Is(err, io.EOF) {
		return true
	}
	e, ok := err.(*errWithCode)
	if ok && errors.Is(e.cause, io.EOF) {
		return true
	}
	return false
}

func isConnEndErr(err error) bool {
	if err == nil {
		return false
	}
	if errors.Is(err, net.ErrClosed) {
		return true
	}
	if errors.Is(err, syscall.ECONNRESET) {
		return true
	}
	if errors.Is(err, io.EOF) {
		return true
	}
	return false
}

// clientNotifiedErr marks an error whose terminal MySQL response packet (or
// failed write attempt) has already been delivered to the client connection so
// outer handlers do not emit a second ERR packet on the same handshake.
type clientNotifiedErr struct {
	cause error
}

func (e *clientNotifiedErr) Error() string {
	return e.cause.Error()
}

func (e *clientNotifiedErr) Unwrap() error {
	return e.cause
}

func markClientNotified(err error) error {
	if err == nil {
		return nil
	}
	if isClientNotified(err) {
		return err
	}
	return &clientNotifiedErr{cause: err}
}

func isClientNotified(err error) bool {
	var notified *clientNotifiedErr
	return errors.As(err, &notified)
}

// connectErr is the error when it is failed to connect to
// backend CN servers. It is used to retry to connect to
// other servers.
type connectErr struct {
	cause error
	// Only set when the initial greeting was rejected before sending auth.
	idMismatch bool
	// timeout indicates if the error is caused by timeout.
	// This helps distinguish between CN being busy (timeout) vs CN being down.
	timeout bool
	// backendErr carries a classified transient MySQL ERR response (20500-20507)
	// returned by the backend during handshake so failover can preserve the
	// last backend error packet if all candidate CNs fail.
	backendErr *backendHandshakeInfo
	cnUUID     string
	cnAddr     string
}

// newConnectErr creates a new connectErr.
func newConnectErr(e error) error {
	return &connectErr{
		cause: e,
	}
}

// newTimeoutConnectErr creates a new connectErr with timeout flag set.
func newTimeoutConnectErr(e error) error {
	return &connectErr{
		cause:   e,
		timeout: true,
	}
}

func newBackendUnavailableConnectErr(cn *CNServer, info backendHandshakeInfo) error {
	infoCopy := info
	var uuid, addr string
	if cn != nil {
		uuid, addr = cn.uuid, cn.addr
	}
	return &connectErr{
		cause:      infoCopy.asError(),
		backendErr: &infoCopy,
		cnUUID:     uuid,
		cnAddr:     addr,
	}
}

func (e *connectErr) Error() string {
	return e.cause.Error()
}

func (e *connectErr) Unwrap() error {
	return e.cause
}

var _ error = (*connectErr)(nil)

// isRetryableErr returns true if it is connectErr.
func isRetryableErr(e error) bool {
	var ce *connectErr
	return errors.As(e, &ce)
}

// isTimeoutErr returns true if it is a timeout connectErr.
func isTimeoutErr(e error) bool {
	var ce *connectErr
	return errors.As(e, &ce) && ce.timeout
}

type backendHandshakeRejectedErr struct {
	cnUUID string
	cnAddr string
	info   backendHandshakeInfo
	cause  error
}

func newBackendRejectedErr(cn *CNServer, info backendHandshakeInfo) error {
	var uuid, addr string
	if cn != nil {
		uuid, addr = cn.uuid, cn.addr
	}
	return &backendHandshakeRejectedErr{
		cnUUID: uuid,
		cnAddr: addr,
		info:   info,
		cause:  info.asError(),
	}
}

func (e *backendHandshakeRejectedErr) Error() string {
	return e.cause.Error()
}

func (e *backendHandshakeRejectedErr) Unwrap() error {
	return e.cause
}

type backendHandshakeProtocolErr struct {
	cnUUID     string
	cnAddr     string
	packetLen  int
	authSwitch bool
}

func newBackendProtocolErr(cn *CNServer, info backendHandshakeInfo, packetLen int) error {
	var uuid, addr string
	if cn != nil {
		uuid, addr = cn.uuid, cn.addr
	}
	return &backendHandshakeProtocolErr{
		cnUUID:     uuid,
		cnAddr:     addr,
		packetLen:  packetLen,
		authSwitch: info.authSwitch,
	}
}

func (e *backendHandshakeProtocolErr) Error() string {
	// This is a proxy protocol error. Wrapping moerr.ErrInternal would
	// expose its MatrixOne code instead of MySQL ER_INTERNAL_ERROR.
	return fmt.Sprintf("the response from cn server is not correct (length=%d, auth_switch=%t)", e.packetLen, e.authSwitch)
}
