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
	"strings"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	"github.com/matrixorigin/matrixone/pkg/sql/plan"
	"github.com/matrixorigin/matrixone/pkg/txn/client"
)

// ViewAdmissionSurface identifies the SQL surface requesting View derivation.
type ViewAdmissionSurface uint8

const (
	ViewAdmissionSurfaceQuery ViewAdmissionSurface = iota
	ViewAdmissionSurfaceShow
	ViewAdmissionSurfaceInfoSchema
)

// ViewAdmissionOutcome distinguishes admitted roots, bulk-filtered invisible
// candidates, and fatal authorization/catalog errors.
type ViewAdmissionOutcome uint8

const (
	ViewAdmissionAdmitted ViewAdmissionOutcome = iota
	ViewAdmissionInvisible
	ViewAdmissionDenied
)

func (tcc *TxnCompilerContext) NewViewMetadataAuthorizer(surface ViewAdmissionSurface) ViewSchemaAuthorizer {
	return func(ctx context.Context, database, name string, snapshot *plan.Snapshot) error {
		if tcc == nil {
			return moerr.NewInternalError(ctx, "missing compiler context for view admission")
		}
		ses, ok := tcc.GetSession().(*Session)
		if !ok || ses == nil {
			return moerr.NewInternalError(ctx, "missing session for view admission")
		}
		outcome, err := AdmitViewSurface(ctx, ses, surface, database, name, snapshot)
		if err != nil {
			return err
		}
		switch outcome {
		case ViewAdmissionAdmitted:
			return nil
		case ViewAdmissionInvisible:
			return plan.ErrViewSchemaInvisible
		default:
			return moerr.NewInternalError(ctx, "view schema access denied")
		}
	}
}

// AdmitViewSurface enforces T/A separation for a single View root in domain A.
// Bulk I_S scans treat ViewAdmissionInvisible as zero binder work and zero
// rows, while catalog/RPC/authorization read failures remain fatal.
func AdmitViewSurface(
	ctx context.Context,
	ses *Session,
	surface ViewAdmissionSurface,
	database, name string,
	snapshot *plan.Snapshot,
) (ViewAdmissionOutcome, error) {
	if ses == nil {
		return ViewAdmissionDenied, moerr.NewInternalError(ctx, "missing session for view admission")
	}
	catalogCtx := plan.ViewSchemaCatalogContext(ctx)
	if err := catalogCtx.Err(); err != nil {
		return ViewAdmissionDenied, err
	}
	if epoch := authorizationEpochFor(catalogCtx, ses); epoch != nil {
		if rewriteRuleSessionIdentity(ses) != epoch.identity {
			return ViewAdmissionDenied, moerr.NewInternalError(catalogCtx, "authorization principal changed during statement")
		}
	}

	callerAccount := ses.GetAccountId()
	if snapshot != nil && snapshot.Tenant != nil && snapshot.Tenant.TenantID != callerAccount {
		tenant := ses.GetTenantInfo()
		if callerAccount != sysAccountID ||
			tenant == nil || !tenant.IsAdminRole() ||
			snapshot.ExtraInfo == nil ||
			snapshot.ExtraInfo.Level != tree.SNAPSHOTLEVELACCOUNT.String() ||
			snapshot.ExtraInfo.ObjId != uint64(snapshot.Tenant.TenantID) {
			return ViewAdmissionDenied, moerr.NewInvalidInput(catalogCtx, "cross-account snapshot metadata requires the system admin account and matching snapshot scope")
		}
		return ViewAdmissionAdmitted, nil
	}

	switch surface {
	case ViewAdmissionSurfaceQuery:
		if tenant := ses.GetTenantInfo(); tenant != nil && tenant.IsAdminRole() {
			return ViewAdmissionAdmitted, nil
		}
		if strings.EqualFold(database, "information_schema") {
			return ViewAdmissionAdmitted, nil
		}
		entry := privilegeEntriesMap[PrivilegeTypeSelect]
		entry.privilegeEntryTyp = privilegeEntryTypeGeneral
		entry.objType = objectTypeView
		entry.databaseName = database
		entry.tableName = name
		priv := &privilege{
			objType: objectTypeView,
			entries: []privilegeEntry{entry},
		}
		allowed, _, err := determineUserHasPrivilegeSet(catalogCtx, ses, priv)
		if err != nil {
			return ViewAdmissionDenied, err
		}
		if !allowed {
			return ViewAdmissionDenied, moerr.NewInternalError(catalogCtx, "do not have privilege to execute the statement")
		}
		return ViewAdmissionAdmitted, nil

	case ViewAdmissionSurfaceShow:
		if isSystemVisibleMetadataDatabase(database, ses) {
			return ViewAdmissionAdmitted, nil
		}
		stmt := showColumnsAdmissionStmt(database, name)
		allowed, _, err := authenticateShowMetadata(catalogCtx, ses, stmt)
		if err != nil {
			return ViewAdmissionDenied, err
		}
		if !allowed {
			uncommittedAllowed, uncommittedErr := admitUncommittedLocalRelation(catalogCtx, ses, database, name)
			if uncommittedErr != nil {
				return ViewAdmissionDenied, uncommittedErr
			}
			if uncommittedAllowed {
				return ViewAdmissionAdmitted, nil
			}
			return ViewAdmissionDenied, moerr.NewInternalError(catalogCtx, "do not have privilege to execute the statement")
		}
		covered, subErr := checkSubscriptionShowCoverage(catalogCtx, ses, database, name)
		if subErr != nil {
			return ViewAdmissionDenied, subErr
		}
		if !covered {
			return ViewAdmissionInvisible, nil
		}
		return ViewAdmissionAdmitted, nil

	case ViewAdmissionSurfaceInfoSchema:
		if database == "" || name == "" {
			return ViewAdmissionInvisible, nil
		}
		if isSystemVisibleMetadataDatabase(database, ses) {
			return ViewAdmissionAdmitted, nil
		}
		if epoch := authorizationEpochFor(ctx, ses); epoch != nil {
			return admitInfoSchemaFromEpoch(catalogCtx, ses, epoch, database, name)
		}
		stmt := showColumnsAdmissionStmt(database, name)
		allowed, _, err := authenticateShowMetadata(catalogCtx, ses, stmt)
		if err != nil {
			return ViewAdmissionDenied, err
		}
		if !allowed {
			uncommittedAllowed, uncommittedErr := admitUncommittedLocalRelation(catalogCtx, ses, database, name)
			if uncommittedErr != nil {
				return ViewAdmissionDenied, uncommittedErr
			}
			if uncommittedAllowed {
				return ViewAdmissionAdmitted, nil
			}
			return ViewAdmissionInvisible, nil
		}
		covered, subErr := checkSubscriptionShowCoverage(catalogCtx, ses, database, name)
		if subErr != nil {
			return ViewAdmissionDenied, subErr
		}
		if !covered {
			return ViewAdmissionInvisible, nil
		}
		return ViewAdmissionAdmitted, nil

	default:
		return ViewAdmissionDenied, moerr.NewInternalErrorf(catalogCtx, "unsupported view admission surface %d", surface)
	}
}

func admitInfoSchemaFromEpoch(
	catalogCtx context.Context,
	ses *Session,
	epoch *authorizationEpoch,
	database string,
	name string,
) (ViewAdmissionOutcome, error) {
	res, err := epoch.checkInfoSchemaCandidate(catalogCtx, ses, database, name, currentProtocolVersion(ses.GetProc()))
	if err != nil {
		return ViewAdmissionDenied, err
	}
	if res.visible {
		if res.relID != 0 {
			relID, found, relErr := resolveUserTxnLocalRelationID(catalogCtx, ses, database, name)
			if relErr != nil {
				return ViewAdmissionDenied, relErr
			}
			if found && relID != 0 && relID != res.relID {
				uncommittedAllowed, uncommittedErr := verifyUncommittedLocalRelationInAuthSnapshot(catalogCtx, ses, database, name, relID)
				if uncommittedErr != nil {
					return ViewAdmissionDenied, uncommittedErr
				}
				if uncommittedAllowed {
					return ViewAdmissionAdmitted, nil
				}
				return ViewAdmissionInvisible, nil
			}
		}
		return ViewAdmissionAdmitted, nil
	}
	if res.subAllowed {
		if res.subConfirmedAbsent || (res.subMeta != nil && !subscriptionCoversTable(res.subMeta, name)) {
			return ViewAdmissionInvisible, nil
		}
		return ViewAdmissionAdmitted, nil
	}
	uncommittedAllowed, uncommittedErr := admitUncommittedLocalRelation(catalogCtx, ses, database, name)
	if uncommittedErr != nil {
		return ViewAdmissionDenied, uncommittedErr
	}
	if uncommittedAllowed {
		return ViewAdmissionAdmitted, nil
	}
	return ViewAdmissionInvisible, nil
}

func resolveUserTxnLocalRelationID(catalogCtx context.Context, ses *Session, database, name string) (uint64, bool, error) {
	if err := catalogCtx.Err(); err != nil {
		return 0, false, err
	}
	if ses == nil || database == "" || name == "" || ses.GetTxnHandler() == nil {
		return 0, false, nil
	}
	userTxn := ses.GetTxnHandler().GetTxn()
	if userTxn == nil {
		return 0, false, nil
	}
	pu := getPu(ses.GetService())
	if pu == nil || pu.StorageEngine == nil {
		return 0, false, nil
	}
	dbMeta, dbErr := pu.StorageEngine.Database(catalogCtx, database, userTxn)
	if dbErr != nil {
		if moerr.IsMoErrCode(dbErr, moerr.OkExpectedEOB) ||
			moerr.IsMoErrCode(dbErr, moerr.ErrBadDB) {
			return 0, false, nil
		}
		return 0, false, dbErr
	}
	if dbMeta == nil || dbMeta.IsSubscription(catalogCtx) {
		return 0, false, nil
	}
	rel, relErr := dbMeta.Relation(catalogCtx, name, nil)
	if relErr != nil {
		if moerr.IsMoErrCode(relErr, moerr.OkExpectedEOB) ||
			moerr.IsMoErrCode(relErr, moerr.ErrNoSuchTable) {
			return 0, false, nil
		}
		return 0, false, relErr
	}
	if rel == nil {
		return 0, false, nil
	}
	return rel.GetTableID(catalogCtx), true, nil
}

func admitUncommittedLocalRelation(catalogCtx context.Context, ses *Session, database, name string) (bool, error) {
	relID, found, err := resolveUserTxnLocalRelationID(catalogCtx, ses, database, name)
	if err != nil {
		return false, err
	}
	if !found || relID == 0 {
		return false, nil
	}
	userTxn := ses.GetTxnHandler().GetTxn()
	if userTxn == nil {
		return false, nil
	}
	ws, ok := userTxn.GetWorkspace().(client.TableCreationView)
	if !ok || !ws.IsTableCreatedInTxn(relID) {
		return false, nil
	}
	return verifyUncommittedLocalRelationInAuthSnapshot(catalogCtx, ses, database, name, relID)
}

func showColumnsAdmissionStmt(database, name string) *tree.ShowColumns {
	numParts := 1
	if database != "" {
		numParts = 2
	}
	return &tree.ShowColumns{
		DBName: database,
		Table: &tree.UnresolvedObjectName{
			NumParts: numParts,
			Parts:    [3]string{name, database, ""},
		},
	}
}

func isSystemVisibleMetadataDatabase(database string, ses *Session) bool {
	if strings.EqualFold(database, "information_schema") {
		return true
	}
	if ses == nil || ses.GetAccountId() != sysAccountID {
		return false
	}
	tenant := ses.GetTenantInfo()
	if tenant == nil || !tenant.IsAdminRole() {
		return false
	}
	switch strings.ToLower(database) {
	case "mo_catalog", "mysql", "system", "system_metrics", "mo_task", "mo_debug":
		return true
	default:
		return false
	}
}
