// Copyright 2022 Matrix Origin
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
	"fmt"
	"math"
	"sync"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	planPb "github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/perfcounter"

	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/common/runtime"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/defines"
	ie "github.com/matrixorigin/matrixone/pkg/util/internalExecutor"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
)

const DefaultTenantMoAdmin = "sys:internal:moadmin"

func applyOverride(ctx context.Context, sess *Session, opts ie.SessionOverrideOptions) error {
	if opts.Database != nil {
		sess.SetDatabaseName(*opts.Database)
	}

	if opts.Username != nil {
		principal, err := GetTenantInfo(ctx, *opts.Username)
		if err != nil {
			return err
		}
		if acc := sess.GetTenantInfo(); acc != nil {
			acc.SetUser(principal.GetUser())
		}
		sess.respr.SetStr(USERNAME, *opts.Username)
	}

	if opts.IsInternal != nil {
		sess.isInternal = *opts.IsInternal
	}

	acc := sess.GetTenantInfo()
	if acc != nil {
		if opts.AccountId != nil {
			acc.SetTenantID(*opts.AccountId)
		}

		if opts.UserId != nil {
			acc.SetUserID(*opts.UserId)
		}

		if opts.DefaultRoleId != nil {
			acc.SetDefaultRoleID(*opts.DefaultRoleId)
		}
	}
	return nil
}

// Overrides carry the selected numeric role, which can differ from the role
// in the login name after SET ROLE. Bind policy names after both override layers.
func bindInternalSessionPrincipal(ctx context.Context, sess *Session) error {
	acc := sess.GetTenantInfo()
	bh := sess.GetBackgroundExec(ctx)
	defer bh.Close()
	accountID := acc.GetTenantID()
	accountName := sysAccountName
	if accountID != sysAccountID {
		sysCtx := defines.AttachAccountId(ctx, sysAccountID)
		bh.ClearExecResultSet()
		if err := bh.Exec(sysCtx, fmt.Sprintf("select account_name from mo_catalog.mo_account where account_id = %d", accountID)); err != nil {
			return err
		}
		rows, err := getResultSet(sysCtx, bh)
		if err != nil {
			return err
		}
		if !execResultArrayHasData(rows) {
			return moerr.NewInternalErrorf(ctx, "there is no account id %d", accountID)
		}
		accountName, err = rows[0].GetString(sysCtx, 0, 0)
		if err != nil {
			return err
		}
	}
	roleName, err := getRoleNameByIDWithBackgroundExec(defines.AttachAccountId(ctx, accountID), bh, acc.GetDefaultRoleID())
	if err != nil {
		return err
	}
	acc.mu.Lock()
	acc.Tenant = accountName
	acc.DefaultRole = roleName
	acc.mu.Unlock()
	return nil
}

type internalExecutor struct {
	sync.Mutex
	service      string
	proto        *internalProtocol
	baseSessOpts ie.SessionOverrideOptions
}

func NewInternalExecutor(
	service string,
) *internalExecutor {
	return newIe(service)
}

func newIe(
	service string,
) *internalExecutor {
	proto := &internalProtocol{result: &internalExecResult{}}
	ret := &internalExecutor{
		service:      service,
		proto:        proto,
		baseSessOpts: ie.NewOptsBuilder().Finish(),
	}
	return ret
}

type internalExecResult struct {
	affectedRows uint64
	resultSet    *MysqlResultSet
	dropped      uint64
	err          error
}

func (res *internalExecResult) Error() error {
	return res.err
}

func (res *internalExecResult) ColumnCount() uint64 {
	return res.resultSet.GetColumnCount()
}

func (res *internalExecResult) Column(ctx context.Context, i uint64) (name string, typ uint8, signed bool, err error) {
	col, err := res.resultSet.GetColumn(ctx, i)
	if err == nil {
		name = col.Name()
		typ = uint8(col.ColumnType())
		signed = col.IsSigned()
	}
	return
}

func (res *internalExecResult) RowCount() uint64 {
	return res.resultSet.GetRowCount()
}

func (res *internalExecResult) Row(ctx context.Context, i uint64) ([]interface{}, error) {
	return res.resultSet.GetRow(ctx, i)
}

func (res *internalExecResult) Value(ctx context.Context, ridx uint64, cidx uint64) (interface{}, error) {
	return res.resultSet.GetValue(ctx, ridx, cidx)
}

func (res *internalExecResult) GetUint64(ctx context.Context, ridx uint64, cidx uint64) (uint64, error) {
	return res.resultSet.GetUint64(ctx, ridx, cidx)
}

func (res *internalExecResult) GetString(ctx context.Context, ridx uint64, cidx uint64) (string, error) {
	return res.resultSet.GetString(ctx, ridx, cidx)
}

func (res *internalExecResult) GetFloat64(ctx context.Context, ridx uint64, cidx uint64) (float64, error) {
	return res.resultSet.GetFloat64(ctx, ridx, cidx)
}

func (ie *internalExecutor) Exec(ctx context.Context, sql string, opts ie.SessionOverrideOptions) (err error) {
	_, err = ie.ExecWithStatus(ctx, sql, opts)
	return err
}

func (ie *internalExecutor) ExecWithStatus(ctx context.Context, sql string, opts ie.SessionOverrideOptions) (status ie.InternalExecStatus, err error) {
	ie.Lock()
	defer ie.Unlock()
	var cancel context.CancelFunc
	ctx, cancel = context.WithTimeoutCause(ctx, getPu(ie.service).SV.SessionTimeout.Duration, moerr.CauseInternalExecutorExec)
	defer cancel()
	sess, err := ie.newCmdSession(ctx, opts)
	if err != nil {
		return status, err
	}
	defer func() {
		sess.Close()
	}()
	sess.EnterFPrint(FPInternalExecutorExec)
	defer sess.ExitFPrint(FPInternalExecutorExec)
	ie.proto.stashResult = false
	if sql == "" {
		return status, nil
	}
	tempExecCtx := ExecCtx{
		reqCtx: ctx,
		ses:    sess,
	}
	defer tempExecCtx.Close()
	err = doComQuery(sess, &tempExecCtx, &UserInput{sql: sql, internalSQLSource: ie.usesDefaultSystemPrincipal(sess, opts)})
	res := ie.proto.swapOutResult()
	status.AffectedRows = res.affectedRows
	if err != nil {
		return status, moerr.AttachCause(ctx, err)
	}
	return status, nil
}

func (ie *internalExecutor) Query(ctx context.Context, sql string, opts ie.SessionOverrideOptions) ie.InternalExecResult {
	ie.Lock()
	defer ie.Unlock()
	var cancel context.CancelFunc
	ctx, cancel = context.WithTimeoutCause(ctx, getPu(ie.service).SV.SessionTimeout.Duration, moerr.CauseInternalExecutorQuery)
	defer cancel()
	sess, err := ie.newCmdSession(ctx, opts)
	if err != nil {
		return &internalExecResult{resultSet: &MysqlResultSet{}, err: err}
	}
	defer sess.Close()
	sess.EnterFPrint(FPInternalExecutorQuery)
	defer sess.ExitFPrint(FPInternalExecutorQuery)
	ie.proto.stashResult = true
	sess.Debug(ctx, "internalExecutor new session")
	tempExecCtx := ExecCtx{
		reqCtx: ctx,
		ses:    sess,
	}
	defer tempExecCtx.Close()
	err = doComQuery(sess, &tempExecCtx, &UserInput{sql: sql, internalSQLSource: ie.usesDefaultSystemPrincipal(sess, opts)})
	res := ie.proto.swapOutResult()
	res.err = moerr.AttachCause(ctx, err)
	return res
}

func (ie *internalExecutor) newCmdSession(ctx context.Context, opts ie.SessionOverrideOptions) (*Session, error) {
	// Use the Mid configuration for session. We can make Mid a configuration
	// param, or, compute from GuestMmuLimitation.   Lazy.
	//
	// XXX MPOOL
	// Cannot use Mid.   Turns out we create a Session for *EVERY QUERY*
	// If we preallocate anything, we will explode.
	//
	// Session does not have a close call.   We need a Close() call in the Exec/Query method above.
	//
	mp, err := mpool.NewMPool("internal_exec_cmd_session", getPu(ie.service).SV.GuestMmuLimitation, mpool.NoFixed)
	if err != nil {
		getLogger(ie.service).Fatal("internalExecutor cannot create mpool in newCmdSession")
		panic(err)
	}
	sess := NewSession(ctx, ie.service, ie.proto, mp)
	sess.disableTrace = true

	var t *TenantInfo
	if accountId, err := defines.GetAccountId(ctx); err == nil {
		t = &TenantInfo{
			TenantID:      accountId,
			UserID:        defines.GetUserId(ctx),
			DefaultRoleID: defines.GetRoleId(ctx),
		}
		if accountId == sysAccountID {
			t.Tenant = sysAccountName // fixme: fix empty tencent value, while do metric collection.
			t.User = "internal"
			// more details in authenticateUserCanExecuteStatementWithObjectTypeNone()
			t.DefaultRole = moAdminRoleName
		}
	} else {
		t, _ = GetTenantInfo(ctx, DefaultTenantMoAdmin)
	}
	sess.SetTenantInfo(t)
	if err := applyOverride(ctx, sess, ie.baseSessOpts); err != nil {
		sess.Close()
		return nil, err
	}
	if err := applyOverride(ctx, sess, opts); err != nil {
		sess.Close()
		return nil, err
	}

	//make sure init tasks can see the prev task's data
	now, _ := runtime.ServiceRuntime(ie.service).Clock().Now()
	sess.lastCommitTS = now

	if ie.usesDefaultSystemPrincipal(sess, opts) {
		// The unnamed system administrator uses reserved user ID 0, whose catalog
		// name is root, not the synthetic SQL-source name "internal". Bind
		// after both override layers without changing explicit definers or
		// bypassing current-principal/role authorization. Other selected roles
		// keep their existing fail-closed identity rather than borrowing moadmin.
		t.mu.Lock()
		t.Tenant = sysAccountName
		t.User = rootName
		if t.DefaultRoleID == moAdminRoleID {
			t.DefaultRole = moAdminRoleName
		}
		t.mu.Unlock()
	} else if ie.baseSessOpts.Username != nil || opts.Username != nil {
		if err := bindInternalSessionPrincipal(ctx, sess); err != nil {
			sess.Close()
			return nil, err
		}
	}

	sess.initLogger()
	return sess, nil
}

func (ie *internalExecutor) usesDefaultSystemPrincipal(sess *Session, opts ie.SessionOverrideOptions) bool {
	principal := sess.GetTenantInfo()
	return ie.baseSessOpts.Username == nil && opts.Username == nil &&
		principal.GetTenantID() == sysAccountID && principal.GetUserID() == rootID &&
		principal.GetDefaultRoleID() == moAdminRoleID
}

func (ie *internalExecutor) ApplySessionOverride(opts ie.SessionOverrideOptions) {
	ie.baseSessOpts = opts
}

// func showCaller() {
// 	pc, _, _, _ := runtime.Caller(1)
// 	callFunc := runtime.FuncForPC(pc)
// 	logutil.Infof("[Metric] called: %s", callFunc.Name())
// }

var _ MysqlRrWr = &internalProtocol{}

type internalProtocol struct {
	sync.Mutex
	stashResult bool
	result      *internalExecResult
	database    string
	username    string
}

func (ip *internalProtocol) WriteResultSetRow2(mrs *MysqlResultSet, colSlices *ColumnSlices, count uint64) error {
	return nil
}

func (ip *internalProtocol) FreeLoadLocal() {
}

func (ip *internalProtocol) GetStr(id PropertyID) string {
	switch id {
	case USERNAME:
		return ip.GetUserName()
	case DBNAME:
		return ip.GetDatabaseName()
	case PEER:
		return ip.Peer()
	}
	return ""
}
func (ip *internalProtocol) SetStr(id PropertyID, val string) {
	switch id {
	case USERNAME:
		ip.SetUserName(val)
	case DBNAME:
		ip.SetDatabaseName(val)
	}
}
func (ip *internalProtocol) SetU32(PropertyID, uint32) {}
func (ip *internalProtocol) GetU32(id PropertyID) uint32 {
	switch id {
	case CONNID:
		return ip.ConnectionID()
	case CAPABILITY:
		return CLIENT_FOUND_ROWS
	}
	return math.MaxUint32
}
func (ip *internalProtocol) SetU8(PropertyID, uint8) {}
func (ip *internalProtocol) GetU8(PropertyID) uint8 {
	return 0
}
func (ip *internalProtocol) SetBool(PropertyID, bool) {}
func (ip *internalProtocol) GetBool(PropertyID) bool {
	return false
}

func (ip *internalProtocol) Write(execCtx *ExecCtx, crs *perfcounter.CounterSet, bat *batch.Batch) error {
	// init ip.result.resultSet
	mrs := execCtx.ses.GetMysqlResultSet()
	res := ip.result.resultSet
	if res == nil {
		res = &MysqlResultSet{}
		ip.result.resultSet = res
		for _, col := range mrs.Columns {
			res.AddColumn(col)
		}
	}

	// copy into result set
	err := fillResultSet(execCtx.reqCtx, bat, execCtx.ses, res)
	if err != nil {
		return err
	}
	ip.result.affectedRows += uint64(bat.RowCount())
	return nil
}

func (ip *internalProtocol) WriteHandshake() error {
	return nil
}

func (ip *internalProtocol) WriteOK(affectedRows, lastInsertId uint64, status, warnings uint16, message string) error {
	ip.result.affectedRows = affectedRows
	return nil
}

func (ip *internalProtocol) WriteOKtWithEOF(affectedRows, lastInsertId uint64, status, warnings uint16, message string) error {
	return nil
}

func (ip *internalProtocol) WriteEOF(warnings, status uint16) error {
	return nil
}

func (ip *internalProtocol) WriteEOFIF(warnings uint16, status uint16) error {
	return nil
}

func (ip *internalProtocol) WriteEOFIFAndNoFlush(warnings uint16, status uint16) error {
	return nil
}

func (ip *internalProtocol) WriteEOFOrOK(warnings uint16, status uint16) error {
	return nil
}

func (ip *internalProtocol) WriteERR(errorCode uint16, sqlState, errorMessage string) error {
	return nil
}

func (ip *internalProtocol) WriteLengthEncodedNumber(u uint64) error {
	return nil
}

func (ip *internalProtocol) WriteColumnDef(ctx context.Context, column Column, i int) error {
	return nil
}

func (ip *internalProtocol) WriteRow() error {
	//TODO implement me
	panic("implement me")
}

func (ip *internalProtocol) WriteTextRow() error {
	//TODO implement me
	panic("implement me")
}

func (ip *internalProtocol) WriteBinaryRow() error {
	//TODO implement me
	panic("implement me")
}

func (ip *internalProtocol) WriteResponse(ctx context.Context, resp *Response) error {
	ip.Lock()
	defer ip.Unlock()
	ip.ResetStatistics()
	if resp.category == ResultResponse {
		if mer := resp.data.(*MysqlExecutionResult); mer != nil && mer.Mrs() != nil {
			ip.sendRows(mer.Mrs(), mer.mrs.GetRowCount())
		}
	} else {
		// OkResponse. this is NOT ErrorResponse because error will be returned by doComQuery
		ip.result.affectedRows = resp.affectedRows
	}
	return nil
}

func (ip *internalProtocol) WritePrepareResponse(ctx context.Context, stmt *PrepareStmt) error {
	return nil
}

func (ip *internalProtocol) Read() ([]byte, error) {
	//TODO implement me
	panic("implement me")
}

func (ip *internalProtocol) ReadLoadLocalPacket() ([]byte, error) {
	//TODO implement me
	panic("implement me")
}

func (ip *internalProtocol) Free(buf []byte) {
	//TODO implement me
	panic("implement me")
}

func (ip *internalProtocol) UpdateCtx(ctx context.Context) {

}

func (ip *internalProtocol) GetCapability() uint32 {
	return DefaultCapability
}

func (ip *internalProtocol) SetCapability(uint32) {

}

func (ip *internalProtocol) IsTlsEstablished() bool {
	return true
}

func (ip *internalProtocol) SetTlsEstablished() {
}

func (ip *internalProtocol) HandleHandshake(ctx context.Context, payload []byte) (bool, error) {
	return false, nil
}

func (ip *internalProtocol) Authenticate(ctx context.Context) error {
	return nil
}

func (ip *internalProtocol) GetSequenceId() uint8 {
	return 0
}

func (ip *internalProtocol) SetSequenceID(value uint8) {
}

func (ip *internalProtocol) IsEstablished() bool {
	return true
}

func (ip *internalProtocol) ParseSendLongData(ctx context.Context, proc *process.Process, stmt *PrepareStmt, data []byte, pos int) error {
	return nil
}

func (ip *internalProtocol) ParseExecuteData(ctx context.Context, proc *process.Process, stmt *PrepareStmt, data []byte, pos int) error {
	return nil
}

func (ip *internalProtocol) SetEstablished() {}

// ConnectionID the identity of the client
func (ip *internalProtocol) ConnectionID() uint32 {
	return 74751101
}

// Peer gets the address [Host:Port] of the client
func (ip *internalProtocol) Peer() string {
	return "0.0.0.0:0"
}

func (ip *internalProtocol) GetDatabaseName() string {
	return ip.database
}

func (ip *internalProtocol) SetDatabaseName(database string) {
	ip.database = database
}

func (ip *internalProtocol) GetUserName() string {
	return ip.username
}

func (ip *internalProtocol) SetUserName(username string) {
	ip.username = username
}

func (ip *internalProtocol) Close() {}

// Disconnect for internal protocol does nothing since there's no real network connection
func (ip *internalProtocol) Disconnect() error {
	return nil
}

// sendRows
// case 1: used in WriteResponse and WriteResultSetRow, which are 'copy' op
// case 2: used in Write, which is 'append' op. (deprecated)
func (ip *internalProtocol) sendRows(mrs *MysqlResultSet, cnt uint64) error {
	if ip.stashResult {
		res := ip.result.resultSet
		if res == nil {
			res = &MysqlResultSet{}
			ip.result.resultSet = res
		}

		if res.GetRowCount() > 100 {
			ip.result.dropped += cnt
			return nil
		}

		if res.GetColumnCount() == 0 {
			for _, col := range mrs.Columns {
				res.AddColumn(col)
			}
		}
		colCnt := res.GetColumnCount()
		for i := uint64(0); i < cnt; i++ {
			row := make([]any, colCnt)
			copy(row, mrs.Data[i])
			res.Data = append(res.Data, row)
		}
	}

	ip.result.affectedRows += cnt
	return nil
}

func (ip *internalProtocol) swapOutResult() *internalExecResult {
	ret := ip.result
	if ret.resultSet == nil {
		ret.resultSet = &MysqlResultSet{}
	}
	ip.result = &internalExecResult{}
	return ret
}

func (ip *internalProtocol) WriteResultSetRow(mrs *MysqlResultSet, cnt uint64) error {
	ip.Lock()
	defer ip.Unlock()
	return ip.sendRows(mrs, cnt)
}
func (ip *internalProtocol) WriteColumnDefBytes(payload []byte) error {
	return nil
}

func (ip *internalProtocol) ResetStatistics() {
	ip.result.affectedRows = 0
	ip.result.dropped = 0
	ip.result.err = nil
	ip.result.resultSet = nil
}

func (ip *internalProtocol) Reset(_ *Session) {
	ip.ResetStatistics()
	ip.database = ""
	ip.username = ""
}

func (ip *internalProtocol) CalculateOutTrafficBytes(reset bool) (int64, int64) { return 0, 0 }

func (ip *internalProtocol) WriteLocalInfileRequest(filename string) error {
	return nil
}

func (ip *internalProtocol) MakeColumnDefData(ctx context.Context, columns []*planPb.ColDef, query *planPb.Query) ([][]byte, error) {
	return nil, nil
}
