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
	"fmt"
	"strings"
	"sync/atomic"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/defines"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	pbtxn "github.com/matrixorigin/matrixone/pkg/pb/txn"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	plan2 "github.com/matrixorigin/matrixone/pkg/sql/plan"
)

// ViewMetadataMode identifies the per-tenant view metadata resolution mode
// frozen within a statement's authorization domain A.
type ViewMetadataMode uint8

const (
	ViewMetadataModeUnset   ViewMetadataMode = 0
	ViewMetadataModeCompat  ViewMetadataMode = 1
	ViewMetadataModeDerived ViewMetadataMode = 2
)

// IsValid reports whether m is an explicit compat (0) or derived (1) mode.
func (m ViewMetadataMode) IsValid() bool {
	return m == ViewMetadataModeCompat || m == ViewMetadataModeDerived
}

func (m ViewMetadataMode) String() string {
	switch m {
	case ViewMetadataModeCompat:
		return "compat"
	case ViewMetadataModeDerived:
		return "derived"
	default:
		return "unset"
	}
}

// ParseViewMetadataVersion validates a persisted mo_account.view_metadata_version value.
func ParseViewMetadataVersion(version uint64) (ViewMetadataMode, error) {
	switch version {
	case 0:
		return ViewMetadataModeCompat, nil
	case 1:
		return ViewMetadataModeDerived, nil
	default:
		return ViewMetadataModeUnset, moerr.NewInvalidStateNoCtxf("unsupported mo_account.view_metadata_version %d", version)
	}
}

// statementViewMetadataMode returns the statement's frozen ViewMetadataMode in A.
// When no statement authorizationEpoch is present on ctx, a scoped read-only
// epoch is created and closed around the point read so mode resolution never
// falls back to an older user data transaction T or login-time state.
func statementViewMetadataMode(ctx context.Context, ses *Session) (ViewMetadataMode, error) {
	if ses == nil {
		return ViewMetadataModeUnset, moerr.NewInternalError(ctx, "missing session for view metadata mode")
	}
	if e := authorizationEpochFor(ctx, ses); e != nil {
		return e.ViewMetadataMode(ctx)
	}
	tmpCtx, tmpEpoch := beginAuthorizationEpoch(ctx, ses, nil)
	defer tmpEpoch.end()
	return tmpEpoch.ViewMetadataMode(tmpCtx)
}

// frozenViewMetadataMode returns the mode already frozen on the current
// authorizationEpoch without triggering a point read.
func frozenViewMetadataMode(ctx context.Context, ses *Session) ViewMetadataMode {
	e := authorizationEpochFor(ctx, ses)
	if e == nil {
		return ViewMetadataModeUnset
	}
	e.mu.Lock()
	defer e.mu.Unlock()
	if !e.viewModeSet || e.viewModeErr != nil {
		return ViewMetadataModeUnset
	}
	return e.viewMode
}

func (e *authorizationEpoch) ViewMetadataMode(ctx context.Context) (ViewMetadataMode, error) {
	if err := ctx.Err(); err != nil {
		return ViewMetadataModeUnset, err
	}
	if e == nil || e.owner == nil {
		return ViewMetadataModeUnset, moerr.NewInternalError(ctx, "missing authorization epoch for view metadata mode")
	}
	if rewriteRuleSessionIdentity(e.owner) != e.identity {
		return ViewMetadataModeUnset, moerr.NewInternalError(ctx, "authorization principal changed during statement")
	}
	if account := ctx.Value(defines.TenantIDKey{}); account != nil && account != e.identity.account {
		return ViewMetadataModeUnset, moerr.NewInternalError(ctx, "authorization context account changed during statement")
	}
	for {
		e.mu.Lock()
		if e.ended || e.ctx.Err() != nil || rewriteRuleSessionIdentity(e.owner) != e.identity {
			e.mu.Unlock()
			if err := e.ctx.Err(); err != nil {
				return ViewMetadataModeUnset, err
			}
			return ViewMetadataModeUnset, moerr.NewInternalError(ctx, "authorization statement ended")
		}
		if e.viewModeSet {
			mode, err := e.viewMode, e.viewModeErr
			e.mu.Unlock()
			return mode, err
		}
		if e.viewModeAcquiring {
			if e.viewModePending == nil {
				e.viewModePending = make(chan struct{})
			}
			pending := e.viewModePending
			e.mu.Unlock()
			select {
			case <-pending:
				continue
			case <-ctx.Done():
				return ViewMetadataModeUnset, ctx.Err()
			case <-e.ctx.Done():
				return ViewMetadataModeUnset, e.ctx.Err()
			}
		}
		e.viewModeAcquiring = true
		e.mu.Unlock()

		mode, err := e.loadViewMetadataMode(ctx)
		if callerErr := ctx.Err(); callerErr != nil && e.ctx.Err() == nil {
			e.mu.Lock()
			e.viewModeAcquiring = false
			if e.viewModePending != nil {
				close(e.viewModePending)
				e.viewModePending = nil
			}
			e.mu.Unlock()
			return ViewMetadataModeUnset, callerErr
		}
		e.mu.Lock()
		if e.ended || e.ctx.Err() != nil || rewriteRuleSessionIdentity(e.owner) != e.identity {
			mode = ViewMetadataModeUnset
			err = e.ctx.Err()
			if err == nil {
				err = moerr.NewInternalError(ctx, "authorization statement ended")
			}
		}
		e.viewMode = mode
		e.viewModeErr = err
		e.viewModeSet = true
		e.viewModeAcquiring = false
		if e.viewModePending != nil {
			close(e.viewModePending)
			e.viewModePending = nil
		}
		e.mu.Unlock()
		if err == nil {
			if hookPtr := viewMetadataModeFreezeHook.Load(); hookPtr != nil && *hookPtr != nil {
				(*hookPtr)(ctx, e.identity.account, mode)
			}
		}
		return mode, err
	}
}

type ViewMetadataModeFreezeHook func(ctx context.Context, accountID uint32, mode ViewMetadataMode)

var viewMetadataModeFreezeHook atomic.Pointer[ViewMetadataModeFreezeHook]

// SetViewMetadataModeFreezeHookForTest installs a test-only callback invoked
// right after an authorizationEpoch freezes a ViewMetadataMode.
func SetViewMetadataModeFreezeHookForTest(hook ViewMetadataModeFreezeHook) func() {
	if hook == nil {
		prev := viewMetadataModeFreezeHook.Swap(nil)
		return func() { viewMetadataModeFreezeHook.Store(prev) }
	}
	prev := viewMetadataModeFreezeHook.Swap(&hook)
	return func() { viewMetadataModeFreezeHook.Store(prev) }
}

func (e *authorizationEpoch) loadViewMetadataMode(ctx context.Context) (_ ViewMetadataMode, retErr error) {
	eng := sessionCatalogEngine(e.owner)
	if eng == nil {
		return ViewMetadataModeUnset, moerr.NewInternalError(ctx, "missing view metadata authorization engine")
	}
	a, err := e.snapshot(defines.AttachAccountId(ctx, e.identity.account), eng)
	if err != nil {
		return ViewMetadataModeUnset, err
	}
	if a == nil {
		return ViewMetadataModeUnset, moerr.NewInternalError(ctx, "missing authorization snapshot for view metadata mode")
	}

	sysCtx := defines.AttachAccount(e.ctx, uint32(sysAccountID), uint32(rootID), uint32(moAdminRoleID))
	readCtx, cancel := context.WithCancel(sysCtx)
	defer cancel()
	if ctx != e && ctx.Done() != e.ctx.Done() {
		if stop := context.AfterFunc(ctx, cancel); stop != nil {
			defer stop()
		}
	}

	readOption := &BackgroundExecOption{
		authorizationSnapshot:      a,
		cancelTxnCreateWithRequest: true,
	}
	bh := e.owner.GetBackgroundExec(readCtx, readOption)
	if bh == nil {
		return ViewMetadataModeUnset, moerr.NewInternalError(ctx, "missing background executor for view metadata mode")
	}
	defer bh.Close()
	if back, ok := bh.(*backExec); ok {
		back.backSes.GetTxnHandler().setSessionTxnIsolation(pbtxn.TxnIsolation_SI)
	}
	if err := bh.Exec(readCtx, "begin;"); err != nil {
		return ViewMetadataModeUnset, err
	}
	defer func() {
		retErr = finishTxn(readCtx, bh, retErr)
	}()

	sql := fmt.Sprintf("select account_id, account_name, view_metadata_version from mo_catalog.mo_account where account_id = %d", e.identity.account)
	erArray, err := executeSQLInBackgroundSession(readCtx, bh, sql)
	if err != nil {
		return ViewMetadataModeUnset, err
	}
	if !execResultArrayHasData(erArray) || erArray[0].GetRowCount() == 0 {
		return ViewMetadataModeUnset, moerr.NewInternalErrorf(ctx, "missing mo_account row for account %d", e.identity.account)
	}
	if erArray[0].GetRowCount() != 1 {
		return ViewMetadataModeUnset, moerr.NewInternalErrorf(ctx, "unexpected mo_account row count %d for account %d", erArray[0].GetRowCount(), e.identity.account)
	}
	isNullID, err := erArray[0].ColumnIsNull(readCtx, 0, 0)
	if err != nil {
		return ViewMetadataModeUnset, err
	}
	isNullName, err := erArray[0].ColumnIsNull(readCtx, 0, 1)
	if err != nil {
		return ViewMetadataModeUnset, err
	}
	isNullVer, err := erArray[0].ColumnIsNull(readCtx, 0, 2)
	if err != nil {
		return ViewMetadataModeUnset, err
	}
	if isNullID || isNullName || isNullVer {
		return ViewMetadataModeUnset, moerr.NewInternalErrorf(ctx, "null view_metadata_version for account %d", e.identity.account)
	}
	rowAccountID, err := erArray[0].GetInt64(readCtx, 0, 0)
	if err != nil {
		return ViewMetadataModeUnset, err
	}
	if rowAccountID != int64(e.identity.account) {
		return ViewMetadataModeUnset, moerr.NewInternalErrorf(ctx, "mo_account row drifted: expected account %d, got %d", e.identity.account, rowAccountID)
	}
	rowAccountName, err := erArray[0].GetString(readCtx, 0, 1)
	if err != nil {
		return ViewMetadataModeUnset, err
	}
	if tenant := e.owner.GetTenantInfo(); tenant != nil && tenant.GetTenant() != "" && !strings.EqualFold(rowAccountName, tenant.GetTenant()) {
		return ViewMetadataModeUnset, moerr.NewInternalErrorf(ctx, "mo_account name drifted: expected %s, got %s", tenant.GetTenant(), rowAccountName)
	}
	rawVersion, err := erArray[0].GetUint64(readCtx, 0, 2)
	if err != nil {
		return ViewMetadataModeUnset, err
	}
	return ParseViewMetadataVersion(rawVersion)
}

func isViewMetadataFeatureFreeAST(stmt tree.Statement) bool {
	if stmt == nil {
		return true
	}
	switch s := stmt.(type) {
	case *tree.ShowColumns, *tree.ShowCreateView:
		return false
	case *tree.ExplainStmt:
		return isViewMetadataFeatureFreeAST(s.Statement)
	case *tree.ExplainAnalyze:
		return isViewMetadataFeatureFreeAST(s.Statement)
	case *tree.ExplainPhyPlan:
		return isViewMetadataFeatureFreeAST(s.Statement)
	default:
		return true
	}
}

func isViewMetadataFeatureFree(stmt tree.Statement, p *plan.Plan) bool {
	if !isViewMetadataFeatureFreeAST(stmt) {
		return false
	}
	if p == nil {
		return false
	}
	if prep := p.GetDcl().GetPrepare(); prep != nil && prep.Plan != nil {
		return isViewMetadataFeatureFree(nil, prep.Plan)
	}
	if ddl := p.GetDdl(); ddl != nil {
		if ddl.GetCreateView() != nil || ddl.GetAlterView() != nil {
			return false
		}
		if ct := ddl.GetCreateTable(); ct != nil && ct.GetTableDef().GetTableType() == catalog.SystemViewRel {
			return false
		}
		return true
	}
	q := p.GetQuery()
	if q == nil {
		return true
	}
	if q.GetViewMetadataDependsOnUdf() || len(q.GetViewReferences()) > 0 || plan2.PreparedPlanDependsOnSubscriptionMetadata(p) {
		return false
	}
	for _, node := range q.GetNodes() {
		if node == nil {
			continue
		}
		if node.TableDef != nil {
			if node.TableDef.TableType == catalog.SystemViewRel || node.TableDef.ViewSql != nil {
				return false
			}
			if node.TableDef.TblFunc != nil && isLogicalViewMetadataTableFunc(node.TableDef.TblFunc.Name) {
				return false
			}
			if isInfoSchemaColumnsTableDef(node.ObjRef, node.TableDef) {
				return false
			}
		}
		if node.ObjRef != nil && isInfoSchemaColumnsObjRef(node.ObjRef) {
			return false
		}
	}
	for _, dep := range q.GetCatalogDependencies() {
		if dep != nil && isInfoSchemaColumnsObjRef(dep) {
			return false
		}
	}
	return true
}

func planHasLogicalViewMetadataTableFunc(p *plan.Plan) bool {
	query := p.GetQuery()
	if query == nil {
		return false
	}
	for _, node := range query.GetNodes() {
		if node != nil && node.GetTableDef().GetTblFunc() != nil && isLogicalViewMetadataTableFunc(node.GetTableDef().GetTblFunc().GetName()) {
			return true
		}
	}
	return false
}

func isLogicalViewMetadataTableFunc(name string) bool {
	switch strings.ToLower(name) {
	case "mo_view_columns", "mo_subscription_view_columns", "mo_subscription_tables":
		return true
	default:
		return false
	}
}

func isInfoSchemaColumnsObjRef(ref *plan.ObjectRef) bool {
	return ref != nil &&
		strings.EqualFold(ref.SchemaName, "information_schema") &&
		strings.EqualFold(ref.ObjName, "columns")
}

func isInfoSchemaColumnsTableDef(ref *plan.ObjectRef, def *plan.TableDef) bool {
	if def == nil {
		return false
	}
	if isInfoSchemaColumnsObjRef(ref) {
		return true
	}
	return ref != nil &&
		strings.EqualFold(ref.SchemaName, "information_schema") &&
		strings.EqualFold(def.Name, "columns")
}
