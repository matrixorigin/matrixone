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

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/defines"
	"github.com/matrixorigin/matrixone/pkg/pb/query"
)

// Session replacement must finish before an ExecCtx binds the old session.
func (rt *Routine) handleSessionCommand(req *Request) error {
	old := rt.getSession()
	ctx, cancel := context.WithTimeout(rt.getCancelRoutineCtx(), rt.getParameters().SessionTimeout.Duration)
	defer cancel()
	ctx = context.WithValue(ctx, defines.NodeIDKey{}, old.GetService())
	rt.proxyCheckoutAllowed.Store(false)
	payload, ok := req.GetData().([]byte)
	var err error
	switch {
	case !ok || (req.cmd == COM_RESET_CONNECTION && len(payload) != 0):
		err = moerr.NewInvalidInput(ctx, "invalid session command")
	case req.cmd == COM_CHANGE_USER:
		err = rt.changeClientUser(ctx, old, payload)
	default:
		err = rt.resetClientSession(ctx, old)
	}
	status := rt.getSession().GetTxnHandler().GetServerStatus()
	response := NewGeneralOkResponse(req.cmd, status)
	if err != nil {
		response = NewGeneralErrorResponse(req.cmd, status, err)
	}
	return rt.getProtocol().WriteResponse(ctx, response)
}

func (rt *Routine) resetClientSession(ctx context.Context, old *Session) error {
	protocol := rt.getProtocol()
	db := old.GetDatabaseName()
	if old.executionAccount.Load() != nil {
		db = ""
	}
	candidate := NewSession(rt.getCancelRoutineCtx(), old.GetService(), protocol, nil)
	candidate.inheritConnectionState(old)
	candidate.clientAddr = old.clientAddr
	candidate.tenant = old.GetTenantInfo().Copy()
	candidate.accountId = candidate.tenant.GetTenantID()
	published := false
	defer func() {
		if !published {
			candidate.ReserveConn()
			candidate.Close()
		}
	}()
	tenant := candidate.GetTenantInfo()
	ctx = defines.AttachAccount(ctx, tenant.GetTenantID(), tenant.GetUserID(), tenant.GetDefaultRoleID())
	if err := candidate.loadCommittedLoginDefaults(ctx); err != nil {
		return err
	}
	packetSize, err := resolveSessionPacketSize(ctx, candidate)
	if err != nil {
		return err
	}
	if err = old.closeForReset(ctx); err != nil {
		return err
	}
	// Match the transport to the published defaults only after the old
	// session has been retired successfully.
	if mp, ok := protocol.(*MysqlProtocolImpl); ok {
		mp.resetWithPacketLimit(candidate, packetSize)
	} else {
		protocol.Reset(candidate)
	}
	candidate.SetDatabaseName(db)
	rt.setSession(candidate)
	candidate.getRoutineManager().sessionManager.AddSession(candidate)
	published = true
	return nil
}

// Only accept the negotiated protocol-4.1 secure-connection format.
// The initial response is never reused: require a fresh native auth exchange.
func changeUserNames(data []byte) (string, string, bool) {
	user, rest, found := bytes.Cut(data, []byte{0})
	if !found || len(user) == 0 || len(rest) == 0 || int(rest[0]) >= len(rest) {
		return "", "", false
	}
	db, tail, found := bytes.Cut(rest[1+int(rest[0]):], []byte{0})
	if !found || len(tail) < 3 || bytes.IndexByte(tail[2:], 0) < 0 {
		return "", "", false
	}
	return string(user), string(db), true
}

func (rt *Routine) changeClientUser(ctx context.Context, old *Session, data []byte) error {
	mp, ok := rt.getProtocol().(*MysqlProtocolImpl)
	const required = CLIENT_PLUGIN_AUTH | CLIENT_SECURE_CONNECTION
	if !ok || mp.GetCapability()&required != required || old.fromProxy || mp.SV.SkipCheckUser {
		return moerr.NewNotSupported(ctx, "CHANGE USER requires direct authenticated plugin connections")
	}
	user, db, ok := changeUserNames(data)
	if !ok {
		return moerr.NewInvalidInput(ctx, "invalid CHANGE USER request")
	}
	previous := mp.GetSalt()
	salt := generate_salt(20)
	mp.SetSalt(salt)
	auth, err := mp.negotiateAuthenticationMethod(ctx)
	mp.SetSalt(previous)
	if err != nil {
		return err
	}
	return rt.replaceAuthenticatedSession(ctx, &query.RefreshSessionAuthRequest{
		UserInput: user, Database: db, ClientAddress: old.clientAddr, AuthResponse: auth, Salt: salt,
		Interactive: mp.GetCapability()&CLIENT_INTERACTIVE != 0,
	}, &query.RefreshSessionAuthResponse{}, false)
}
