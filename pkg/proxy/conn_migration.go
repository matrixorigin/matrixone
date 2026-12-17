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
	"context"
	"time"

	"github.com/petermattis/goid"
	"go.uber.org/zap"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/defines"
	"github.com/matrixorigin/matrixone/pkg/pb/query"
	v2 "github.com/matrixorigin/matrixone/pkg/util/metric/v2"
)

func (c *clientConn) migrateConnFrom(sqlAddr string) (*query.MigrateConnFromResponse, error) {
	return c.migrateConnFromContext(c.ctx, sqlAddr)
}

func (c *clientConn) migrateConnFromContext(
	parent context.Context,
	sqlAddr string,
) (*query.MigrateConnFromResponse, error) {
	if parent == nil {
		parent = context.Background()
	}
	req := c.queryClient.NewRequest(query.CmdMethod_MigrateConnFrom)
	req.MigrateConnFromRequest = &query.MigrateConnFromRequest{
		ConnID:                             c.connID,
		TempTableMigrationSupported:        true,
		LastInsertIDMigrationSupported:     true,
		PreparedStatementProtocolSupported: true,
	}
	ctx, cancel := context.WithTimeoutCause(parent, time.Second*3, moerr.CauseMigrateConnFrom)
	defer cancel()
	addr := getQueryAddress(c.moCluster, sqlAddr)
	if addr == "" {
		return nil, moerr.NewInternalError(parent, "cannot get query service address")
	}
	resp, err := c.queryClient.SendMessage(ctx, addr, req)
	if resp != nil {
		defer c.queryClient.Release(resp)
	}
	if err != nil {
		if c.tun != nil && moerr.IsMoErrCode(err, moerr.OkExpectedNotSafeToStartTransfer) {
			c.tun.rejectPendingLongDataReconciliation()
		}
		return nil, moerr.AttachCause(ctx, err)
	}
	if resp == nil {
		return nil, moerr.NewInternalError(parent, "bad response")
	}
	r := resp.MigrateConnFromResponse
	if r == nil {
		return nil, moerr.NewInternalError(parent, "bad response")
	}
	if r.Principal == nil {
		return nil, moerr.GetOkExpectedNotSafeToStartTransfer()
	}
	// Retain our own scalar identity proof after releasing the RPC envelope.
	principal := *r.Principal
	r.Principal = &principal
	if !r.PreparedStmtCursorsChecked {
		// An older CN cannot attest that its prepared statements are free of
		// active cursors. Their retained results are absent from the snapshot.
		return nil, moerr.GetOkExpectedNotSafeToStartTransfer()
	}
	if !r.LastInsertIDExported {
		// A legacy source cannot distinguish an authoritative zero from a
		// missing LAST_INSERT_ID snapshot. Keep the source session in place
		// instead of allowing the target to observe a fabricated zero.
		return nil, moerr.GetOkExpectedNotSafeToStartTransfer()
	}
	if c.tun != nil && !c.tun.acceptPendingLongDataSnapshot(r.PreparedStmtLongDataChecked) {
		c.tun.rejectPendingLongDataReconciliation()
		return nil, moerr.GetOkExpectedNotSafeToStartTransfer()
	}
	if !r.TempTableStateExported {
		// An older CN cannot distinguish an empty temporary-table snapshot from
		// omitted session state. Refuse the transfer instead of risking silent
		// table loss during a rolling upgrade.
		return nil, moerr.GetOkExpectedNotSafeToStartTransfer()
	}
	if c.tun != nil {
		r.PrepareStmts = c.tun.filterClosedStatementsForMigration(r.PrepareStmts)
	}

	c.log.Info("connection migrate from server", zap.String("server address", addr),
		zap.String("tenant", string(c.clientInfo.Tenant)),
		zap.String("username", c.clientInfo.username),
		zap.Uint32("conn ID", c.connID),
		zap.String("DB", r.DB),
		zap.Int("prepare stmt num", len(r.PrepareStmts)),
		zap.Int64("goId", goid.Get()),
	)

	return r, nil
}

func (c *clientConn) migrateConnTo(sc ServerConn, info *query.MigrateConnFromResponse) error {
	return c.migrateConnToContext(c.ctx, sc, info)
}

func (c *clientConn) migrateConnToContext(
	parent context.Context,
	sc ServerConn,
	info *query.MigrateConnFromResponse,
) error {
	if parent == nil {
		parent = context.Background()
	}
	ctx, cancel := context.WithTimeoutCause(parent, defaultTransferTimeout, moerr.CauseMigrateConnTo)
	defer cancel()

	if info == nil || info.Principal == nil {
		return moerr.GetOkExpectedNotSafeToStartTransfer()
	}
	principal := *info.Principal
	typedMigration := info.UserDefinedVarsExported || info.SystemVariablesExported ||
		info.SystemVariablesSnapshotTooLarge || info.UserDefinedVarsSnapshotTooLarge
	typedMigrationSupported := false
	addr := ""
	if !info.LastInsertIDExported {
		return moerr.GetOkExpectedNotSafeToStartTransfer()
	}
	var requiredProtocol int64
	for _, prepared := range info.PrepareStmts {
		if prepared == nil || prepared.RequiredProtocolVersion < 0 {
			return moerr.NewInvalidInput(ctx, "invalid prepared statement migration contract")
		}
		requiredProtocol = max(requiredProtocol, prepared.RequiredProtocolVersion)
	}
	if typedMigration || info.FoundRows != 0 || info.LastInsertID != 0 ||
		len(info.TempTables) > 0 || requiredProtocol != 0 {
		addr = getQueryAddress(c.moCluster, sc.RawConn().RemoteAddr().String())
		if addr == "" {
			return moerr.NewInternalError(ctx, "cannot get query service address")
		}
		targetProtocol, err := c.getTargetProtocolVersion(ctx, addr)
		if err != nil {
			return err
		}
		typedMigrationSupported = targetProtocol >= defines.MORPCVersion22
		if targetProtocol < requiredProtocol {
			return moerr.NewNotSupportedf(ctx, "prepared statement migration requires protocol version %d", requiredProtocol)
		}
		if info.FoundRows != 0 && targetProtocol < defines.MORPCVersion29 {
			return moerr.NewInternalError(ctx,
				"cannot migrate non-zero FOUND_ROWS state to a pre-v29 target")
		}
		if info.LastInsertID != 0 && targetProtocol < defines.MORPCVersion93 {
			return moerr.NewInternalError(ctx,
				"cannot migrate non-zero LAST_INSERT_ID state to a pre-v93 target")
		}
		if len(info.TempTables) > 0 && targetProtocol < defines.MORPCVersion38 {
			return moerr.NewInternalError(ctx,
				"cannot migrate temporary tables to a pre-v38 target")
		}
		if typedMigrationSupported && info.SystemVariablesSnapshotTooLarge {
			return moerr.NewInternalError(ctx,
				"cannot migrate typed system variables because the snapshot exceeds the connection migration size limit")
		}
		if typedMigrationSupported && info.UserDefinedVarsSnapshotTooLarge {
			return moerr.NewInternalError(ctx,
				"cannot migrate typed user variables because the snapshot exceeds the connection migration size limit")
		}
	}
	// Only two authoritative snapshots can bypass both SET journals.
	if (c.migration.journalDropped || c.tun != nil && c.tun.journalIncomplete.Load()) &&
		(!typedMigrationSupported || !info.UserDefinedVarsExported || !info.SystemVariablesExported) {
		return moerr.GetOkExpectedNotSafeToStartTransfer()
	}
	// A missing replayability attestation is unsafe too, including legacy
	// exports that cannot prove the effective login baseline.
	useRawReplay := !typedMigrationSupported || !info.UserDefinedVarsExported
	if useRawReplay && !info.UserDefinedVarsReplayable {
		return moerr.NewInternalError(ctx, "cannot migrate user variables without a typed snapshot or complete raw replay")
	}
	if (useRawReplay || !info.SystemVariablesExported) && !info.SystemVariablesReplayable {
		return moerr.NewInternalError(ctx, "cannot migrate system variables without a typed snapshot or complete raw replay")
	}

	// Authenticate identity before any initialization or raw SET replay. The
	// final import repeats this check; successful login alone proves no identity.
	if addr == "" {
		addr = getQueryAddress(c.moCluster, sc.RawConn().RemoteAddr().String())
	}
	if addr == "" {
		return moerr.NewInternalError(ctx, "cannot get query service address")
	}
	if err := c.sendMigrationWithPrincipal(ctx, addr, &query.MigrateConnToRequest{
		ConnID:              c.connID,
		Principal:           &principal,
		VerifyPrincipalOnly: true,
	}); err != nil {
		return err
	}

	// Before migrate session info with RPC, we need to execute some
	// SQLs to initialize the session and account in handler.
	// Currently, the session variable transferred is not used anywhere else,
	// and just used here.
	ok, err := execStmtWithContext(ctx, sc, internalStmt{
		cmdType: cmdQuery,
		s:       "/* cloud_nonuser */ set transferred=1;",
	}, nil)
	if err != nil {
		return err
	}
	if !ok {
		return moerr.NewInternalError(ctx, "target rejected migration initialization")
	}

	// Preserve raw replay whenever the target cannot consume typed state or the
	// source did not export evaluated user variables. Typed system variables can
	// still be applied by the target after that replay.
	if useRawReplay {
		for _, stmt := range c.migration.setVarStmts {
			ok, err := execStmtWithContext(ctx, sc, internalStmt{cmdType: cmdQuery, s: stmt}, nil)
			if err != nil {
				v2.ProxyConnectCommonFailCounter.Inc()
				return err
			}
			if !ok {
				v2.ProxyConnectCommonFailCounter.Inc()
				return moerr.NewInternalError(ctx, "target rejected migration SET replay")
			}
		}
	}
	// The final control read above re-arms the frontend IOSession's
	// SessionTimeout. Clear that phase-owned deadline before the backend is
	// handed to the tunnel; otherwise an actively used migrated connection can
	// still expire at the end of the session timeout period.
	if err := clearServerConnReadDeadline(sc); err != nil {
		return moerr.AttachCause(ctx, err)
	}

	// Then, migrate other info with RPC to the verified target.
	c.log.Info("connection migrate to server", zap.String("server address", addr),
		zap.String("tenant", string(c.clientInfo.Tenant)),
		zap.String("username", c.clientInfo.username),
		zap.Uint32("conn ID", c.connID),
		zap.Int64("goId", goid.Get()),
	)
	migration := &query.MigrateConnToRequest{
		ConnID:                    c.connID,
		Principal:                 &principal,
		DB:                        info.DB,
		PrepareStmts:              info.PrepareStmts,
		LastAffectedRows:          info.LastAffectedRows,
		LastInsertID:              info.LastInsertID,
		LastInsertIDExported:      info.LastInsertIDExported,
		FoundRows:                 info.FoundRows,
		UserDefinedVars:           nil,
		UserDefinedVarsExported:   false,
		SystemVariables:           nil,
		SystemVariablesExported:   false,
		UserDefinedVarsReplayable: info.UserDefinedVarsReplayable,
		SystemVariablesReplayable: info.SystemVariablesReplayable,
		TempTables:                info.TempTables,
	}
	if typedMigrationSupported {
		migration.UserDefinedVars = info.UserDefinedVars
		migration.UserDefinedVarsExported = info.UserDefinedVarsExported
		migration.SystemVariables = info.SystemVariables
		migration.SystemVariablesExported = info.SystemVariablesExported
	}
	if typedMigrationSupported && info.UserDefinedVarsExported && !info.SystemVariablesExported {
		migration.SetVarStmts = append([]string(nil), c.migration.systemSetVarStmts...)
	}
	return c.sendMigrationWithPrincipal(ctx, addr, migration)
}

func (c *clientConn) sendMigrationWithPrincipal(ctx context.Context, addr string, migration *query.MigrateConnToRequest) error {
	req := c.queryClient.NewRequest(query.CmdMethod_MigrateConnTo)
	req.MigrateConnToRequest = migration
	resp, err := c.queryClient.SendMessage(ctx, addr, req)
	if resp != nil {
		defer c.queryClient.Release(resp)
	}
	if err != nil {
		return moerr.AttachCause(ctx, err)
	}
	if resp == nil || resp.MigrateConnToResponse == nil ||
		!resp.MigrateConnToResponse.Success || !resp.MigrateConnToResponse.PrincipalVerified {
		return moerr.GetOkExpectedNotSafeToStartTransfer()
	}
	return nil
}

func (c *clientConn) getTargetProtocolVersion(ctx context.Context, addr string) (int64, error) {
	if c.queryClient == nil {
		return 0, moerr.NewInternalError(ctx, "query client is not initialized")
	}
	req := c.queryClient.NewRequest(query.CmdMethod_GetProtocolVersion)
	req.GetProtocolVersion = &query.GetProtocolVersionRequest{}
	resp, err := c.queryClient.SendMessage(ctx, addr, req)
	if err != nil {
		if resp != nil {
			c.queryClient.Release(resp)
		}
		return 0, moerr.AttachCause(ctx, err)
	}
	if resp == nil || resp.GetProtocolVersion == nil {
		if resp != nil {
			c.queryClient.Release(resp)
		}
		return 0, moerr.NewInternalError(ctx, "target query service returned no protocol version")
	}
	version := resp.GetProtocolVersion.Version
	c.queryClient.Release(resp)
	if version <= 0 {
		return 0, moerr.NewInternalErrorf(ctx, "target query service returned invalid protocol version %d", version)
	}
	return version, nil
}

func (c *clientConn) migrateConnContext(
	ctx context.Context,
	prevAddr string,
	sc ServerConn,
) error {
	if ctx == nil {
		ctx = context.Background()
	}
	resp, err := c.migrateConnFromContext(ctx, prevAddr)
	if err != nil {
		return err
	}
	if !resp.UserLevelLockReleaseSupported {
		return moerr.NewInternalError(ctx, "cannot migrate connection from CN without user-level lock release support")
	}
	if len(resp.UserLevelLocks) > 0 {
		return moerr.NewInternalError(ctx, "cannot migrate connection while user-level locks are held")
	}
	if err := c.migrateConnToContext(ctx, sc, resp); err != nil {
		return err
	}
	if c.tun != nil {
		c.tun.clearMigratedStatementState()
	}
	return nil
}
