// Copyright 2026 Matrix Origin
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
	"encoding/json"
	"fmt"
	"net"
	"slices"
	"strconv"
	"strings"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/sqlquote"
	"github.com/matrixorigin/matrixone/pkg/defines"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
)

// Both catalogs are per-account. Use the same view as the native privilege
// check, even if the caller has an older open transaction. Copy out one row
// before closing the executor. An empty result is distinct from a failed read.
func readShowCreateRow(ctx context.Context, ses *Session, query string, cols int, exactKey ...string) ([]string, error) {
	tenant := ses.GetTenantInfo()
	id, err := defines.GetAccountId(ctx)
	if err != nil {
		return nil, err
	}
	if tenant == nil || id != tenant.GetTenantID() {
		return nil, moerr.NewInternalError(ctx, "SHOW CREATE account mismatch")
	}
	bh, _, err := newAuthorizationBackgroundExec(ctx, ses)
	if err != nil {
		return nil, err
	}
	defer bh.Close()
	if err = bh.Exec(ctx, query); err != nil {
		return nil, err
	}
	results, err := getResultSet(ctx, bh)
	if err != nil {
		return nil, err
	}
	if !execResultArrayHasData(results) {
		return nil, nil
	}
	r := results[0]
	if len(results) != 1 || r.GetColumnCount() != uint64(cols) {
		return nil, moerr.NewInternalError(ctx, "invalid SHOW CREATE catalog result")
	}
	values := make([]string, cols)
	for i := range values {
		values[i], err = r.GetString(ctx, 0, uint64(i))
		if err != nil {
			return nil, err
		}
	}
	if r.GetRowCount() > 1 && (len(exactKey) == 0 || !slices.Equal(values[:len(exactKey)], exactKey)) {
		return nil, moerr.NewInvalidInput(ctx, "ambiguous SHOW CREATE object name")
	}
	return values, nil
}

// Reuse the grant alternatives for the corresponding CREATE. SHOW only reads
// metadata, so write policy and DDL target checks do not apply. The catalog
// read still verifies the account even for internal or trusted sessions.
func canShowCreate(ctx context.Context, ses *Session, create tree.Statement, db string) (bool, error) {
	if pu := getPuIfPresent(ses.GetService()); ses.skipAuthForSpecialUser() ||
		(pu != nil && pu.SV != nil && pu.SV.SkipCheckPrivilege) {
		return true, nil
	}
	priv := determinePrivilegeSetOfStatement(create)
	priv.writeDatabaseAndTableDirectly = false
	priv.writeDatabaseTargets = nil
	for i := range priv.entries {
		priv.entries[i].databaseName = db
	}
	allowed, _, _, err := determineUserHasPrivilegeSet(ctx, ses, priv)
	return allowed, err
}

func showCreateProcedure(ctx context.Context, ses *Session, st *tree.ShowCreateProcedure) error {
	row, err := lookupShowCreateProcedure(ctx, ses, st)
	if err != nil {
		return err
	}
	return sendShowCreateRow(ctx, ses, showCreateProcedureColumns(row[1], row[2]), row...)
}

func lookupShowCreateProcedure(ctx context.Context, ses *Session, st *tree.ShowCreateProcedure) ([]string, error) {
	db, name := st.Name.GetDBName(), st.Name.GetTableName()
	if db == "" {
		db = ses.GetTxnCompileCtx().DefaultDatabase()
	}
	if db == "" {
		return nil, moerr.NewNoDB(ctx)
	}
	// Keep an exact match ahead of a case-insensitive match. If two
	// different spellings match only by folding, neither is safe to use.
	sql := fmt.Sprintf(`select db, name, args, lang, body, sql_mode,
  character_set_client, collation_connection, database_collation
  from mo_catalog.mo_stored_procedure
  where lower(db) = lower(%[1]s) and lower(name) = lower(%[2]s)
  order by (db = %[1]s) desc, (name = %[2]s) desc, proc_id limit 2`, sqlquote.String(db), sqlquote.String(name))
	row, err := readShowCreateRow(ctx, ses, sql, 9, db, name)
	if err != nil {
		return nil, err
	}
	// Historical definitions only retained a definer name. That name can
	// be reused after DROP USER. Always require a current grant on the
	// resolved database and hide inaccessible routines like absent ones.
	var visible bool
	if row != nil {
		visible, err = canShowCreate(ctx, ses, &tree.CreateProcedure{}, row[0])
		if err != nil {
			return nil, err
		}
	}
	if !visible {
		return nil, moerr.NewShowCreateNotFound(ctx, moerr.ER_SP_DOES_NOT_EXIST, db+"."+name)
	}
	ddl, err := renderProcedure(ctx, row, ses.sqlModeHasNoBackslashEscapes())
	if err != nil {
		return nil, err
	}
	return []string{row[1], row[5], ddl, row[6], row[7], row[8]}, nil
}

func renderProcedure(ctx context.Context, row []string, noBackslash bool) (string, error) {
	var args []tree.ProcedureArgForMarshal
	if err := json.Unmarshal([]byte(row[2]), &args); err != nil || args == nil {
		return "", moerr.NewInternalError(ctx, "invalid stored procedure arguments")
	}
	opts := []tree.FmtCtxOption{tree.WithQuoteIdentifier(), tree.WithSingleQuoteString()}
	if noBackslash {
		opts = append(opts, tree.WithNoBackslashEscape())
	}
	buf := tree.NewFmtCtx(dialect.MYSQL, opts...)
	buf.WriteString("CREATE PROCEDURE ")
	buf.WriteString(sqlquote.QualifiedIdent(row[0], row[1]))
	buf.WriteByte('(')
	for i, arg := range args {
		if arg.Type == nil || arg.ArgName == "" || arg.InOutType < tree.TYPE_IN || arg.InOutType > tree.TYPE_INOUT {
			return "", moerr.NewInternalError(ctx, "invalid stored procedure parameter")
		}
		if i > 0 {
			buf.WriteString(", ")
		}
		switch arg.InOutType {
		case tree.TYPE_IN:
			buf.WriteString("in ")
		case tree.TYPE_OUT:
			buf.WriteString("out ")
		case tree.TYPE_INOUT:
			buf.WriteString("inout ")
		}
		// The serialized UnresolvedName may lack its private CStr fields.
		tree.NewUnresolvedColName(arg.ArgName).Format(buf)
		buf.WriteByte(' ')
		formatProcedureArgType(buf, arg.Type)
	}
	buf.WriteString(") LANGUAGE ")
	buf.WriteString(sqlquote.StringWithMode(row[3], noBackslash))
	buf.WriteByte(' ')
	buf.WriteString(sqlquote.StringWithMode(row[4], noBackslash))
	return buf.String(), nil
}

// formatProcedureArgType preserves explicit zero-scale floating-point
// declarations (Scale == 0 vs omitted Scale == NotDefineDec) that
// tree.InternalType.Format otherwise omits.
func formatProcedureArgType(buf *tree.FmtCtx, t *tree.T) {
	it := t.InternalType
	if it.Family == tree.ArrayFamily && it.ArrayContents != nil {
		buf.WriteString(strings.ToLower(it.FamilyString))
		buf.WriteByte('(')
		formatProcedureArgType(buf, it.ArrayContents)
		buf.WriteByte(')')
		return
	}
	if (it.Oid == uint32(defines.MYSQL_TYPE_FLOAT) || it.Oid == uint32(defines.MYSQL_TYPE_DOUBLE)) &&
		it.Scale == 0 && (it.DisplayWith > 0 || it.DisplayWith == tree.DefaultDisplayWidth) {
		buf.WriteString(strings.ToLower(it.FamilyString))
		buf.WriteByte('(')
		buf.WriteString(strconv.FormatInt(int64(max(it.DisplayWith, 0)), 10))
		buf.WriteString(", 0)")
		if it.Unsigned {
			buf.WriteString(" unsigned")
		}
		if it.Zerofill {
			buf.WriteString(" zerofill")
		}
		return
	}
	it.Format(buf)
}

func canonicalShowHost(host string) string {
	// InitUser canonicalizes the omitted host and '%' to localhost.
	if host == "" || host == "%" {
		host = rootHost
	}
	return host
}

func lookupShowCreateUser(ctx context.Context, ses *Session, st *tree.ShowCreateUserStmt) ([]string, error) {
	tenant := ses.GetTenantInfo()
	if tenant == nil {
		return nil, moerr.NewInternalError(ctx, "SHOW CREATE USER requires a principal")
	}
	name, host := tenant.GetUser(), rootHost
	if st.User != nil {
		name, host = st.User.Username, st.User.Hostname
	}
	// A name can be reused. Only the authenticated id qualifies for self access.
	predicate := fmt.Sprintf("u.user_id = %d", tenant.GetUserID())
	if name != tenant.GetUser() {
		allowed, err := canShowCreate(ctx, ses, &tree.CreateUser{}, "")
		if err != nil {
			return nil, err
		}
		if !allowed {
			client, _, err := net.SplitHostPort(ses.clientAddr)
			if err != nil {
				client = ses.clientAddr
			}
			return nil, moerr.NewShowCreateUserDenied(ctx, tenant.GetUser(), client)
		}
		predicate = "u.user_name = " + sqlquote.String(name)
	}
	row, err := readShowCreateRow(ctx, ses, `select u.user_name, u.user_host, u.status, coalesce(r.role_name,'')
  from mo_catalog.mo_user u left join mo_catalog.mo_role r on r.role_id = u.default_role
  where `+predicate, 4)
	if err != nil {
		return nil, err
	}
	host = canonicalShowHost(host)
	if row == nil || row[0] != name || st.User != nil && !strings.EqualFold(canonicalShowHost(row[1]), host) {
		target := sqlquote.String(name) + "@" + sqlquote.String(host)
		return nil, moerr.NewShowCreateNotFound(ctx, moerr.ER_CANNOT_USER, target)
	}
	return row, nil
}

func showCreateUser(ctx context.Context, ses *Session, st *tree.ShowCreateUserStmt) error {
	row, err := lookupShowCreateUser(ctx, ses, st)
	if err != nil {
		return err
	}
	tenant := ses.GetTenantInfo()
	noBackslash := ses.sqlModeHasNoBackslashEscapes()
	identity := sqlquote.StringWithMode(row[0], noBackslash) + "@" + sqlquote.StringWithMode(canonicalShowHost(row[1]), noBackslash)
	// InitUser requires a nonempty cleartext password and hashes it on
	// creation. Never select a verifier, or publish a shared placeholder.
	password, err := showCreatePassword(ctx, ses, row[0])
	if err != nil {
		return err
	}
	ddl := "CREATE USER " + identity + " IDENTIFIED BY " + sqlquote.StringWithMode(password, noBackslash)
	if role := row[3]; role != "" && role != publicRoleName && !tenant.IsNameOfAdminRoles(role) {
		ddl += " DEFAULT ROLE " + sqlquote.Ident(role)
	}
	switch row[2] {
	case userStatusLock:
		// The legacy LOCK option creates a lock subject to the timeout.
		ddl += " LOCK"
	case userStatusLockForever:
		ddl += " ACCOUNT LOCK"
	case userStatusUnlock, tree.AccountStatusSuspend.String():
		// CREATE ACCOUNT ... SUSPEND seeds mo_user.status as "suspend" and
		// ALTER ACCOUNT ... OPEN leaves it unchanged; session login treats it as unlocked.
		ddl += " ACCOUNT UNLOCK"
	default:
		return moerr.NewInternalError(ctx, "invalid user status")
	}
	return sendShowCreateRow(ctx, ses, showCreateUserColumns(row[0], row[1]), ddl)
}
