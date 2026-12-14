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

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/defines"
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
		outcome, err := AdmitViewSurfaceWithCandidate(ctx, ses, surface, database, name, plan.ViewSchemaCandidateID(ctx), snapshot)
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
	return AdmitViewSurfaceWithCandidate(ctx, ses, surface, database, name, 0, snapshot)
}

// AdmitViewSurfaceWithCandidate enforces T/A separation while comparing
// authorization against the exact candidate relation ID when supplied.
func AdmitViewSurfaceWithCandidate(
	ctx context.Context,
	ses *Session,
	surface ViewAdmissionSurface,
	database, name string,
	candidateID uint64,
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
		return admitQuerySurface(catalogCtx, ses, database, name, snapshot)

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
			uncommittedAllowed, uncommittedErr := admitUncommittedLocalRelation(catalogCtx, ses, database, name, candidateID, snapshot)
			if uncommittedErr != nil {
				return ViewAdmissionDenied, uncommittedErr
			}
			if uncommittedAllowed {
				return ViewAdmissionAdmitted, nil
			}
			return ViewAdmissionDenied, moerr.NewInternalError(catalogCtx, "do not have privilege to execute the statement")
		}
		covered, isSub, subMeta, subErr := checkSubscriptionShowCoverageWithMeta(catalogCtx, ses, database, name)
		if subErr != nil {
			return ViewAdmissionDenied, subErr
		}
		if !covered {
			return ViewAdmissionInvisible, nil
		}
		if isSub {
			matched, matchErr := candidateMatchesSubscriptionNamespace(catalogCtx, ses, database, name, candidateID, snapshot, subMeta)
			if matchErr != nil {
				return ViewAdmissionDenied, matchErr
			}
			if !matched {
				return ViewAdmissionInvisible, nil
			}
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
			return admitInfoSchemaFromEpoch(catalogCtx, ses, epoch, database, name, candidateID, snapshot)
		}
		stmt := showColumnsAdmissionStmt(database, name)
		allowed, _, err := authenticateShowMetadata(catalogCtx, ses, stmt)
		if err != nil {
			return ViewAdmissionDenied, err
		}
		if !allowed {
			uncommittedAllowed, uncommittedErr := admitUncommittedLocalRelation(catalogCtx, ses, database, name, candidateID, snapshot)
			if uncommittedErr != nil {
				return ViewAdmissionDenied, uncommittedErr
			}
			if uncommittedAllowed {
				return ViewAdmissionAdmitted, nil
			}
			return ViewAdmissionInvisible, nil
		}
		covered, isSub, subMeta, subErr := checkSubscriptionShowCoverageWithMeta(catalogCtx, ses, database, name)
		if subErr != nil {
			return ViewAdmissionDenied, subErr
		}
		if !covered {
			return ViewAdmissionInvisible, nil
		}
		if isSub {
			matched, matchErr := candidateMatchesSubscriptionNamespace(catalogCtx, ses, database, name, candidateID, snapshot, subMeta)
			if matchErr != nil {
				return ViewAdmissionDenied, matchErr
			}
			if !matched {
				return ViewAdmissionInvisible, nil
			}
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
	candidateID uint64,
	snapshot *plan.Snapshot,
) (ViewAdmissionOutcome, error) {
	res, err := epoch.checkInfoSchemaCandidate(catalogCtx, ses, database, name, currentProtocolVersion(ses.GetProc()))
	if err != nil {
		return ViewAdmissionDenied, err
	}
	if res.visible {
		if res.relID != 0 {
			relID, logicalID, found, relErr := resolveCandidateLocalIdentity(catalogCtx, ses, database, name, candidateID, snapshot, res.relID)
			if relErr != nil {
				return ViewAdmissionDenied, relErr
			}
			if found && relID != 0 && relID != res.relID {
				if res.logicalID != 0 && logicalID != 0 && logicalID == res.logicalID {
					return ViewAdmissionAdmitted, nil
				}
				if !isOwnUncommittedCandidate(ses, snapshot, relID) {
					return ViewAdmissionInvisible, nil
				}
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
		matched, matchErr := candidateMatchesSubscriptionNamespace(catalogCtx, ses, database, name, candidateID, snapshot, res.subMeta)
		if matchErr != nil {
			return ViewAdmissionDenied, matchErr
		}
		if !matched {
			return ViewAdmissionInvisible, nil
		}
		return ViewAdmissionAdmitted, nil
	}
	uncommittedAllowed, uncommittedErr := admitUncommittedLocalRelation(catalogCtx, ses, database, name, candidateID, snapshot)
	if uncommittedErr != nil {
		return ViewAdmissionDenied, uncommittedErr
	}
	if uncommittedAllowed {
		return ViewAdmissionAdmitted, nil
	}
	return ViewAdmissionInvisible, nil
}

func candidateMatchesSubscriptionNamespace(
	catalogCtx context.Context,
	ses *Session,
	database, name string,
	candidateID uint64,
	snapshot *plan.Snapshot,
	subMeta *plan.SubscriptionMeta,
) (bool, error) {
	if err := catalogCtx.Err(); err != nil {
		return false, err
	}
	if ses == nil || database == "" || ses.GetTxnHandler() == nil {
		return true, nil
	}
	userTxn := ses.GetTxnHandler().GetTxn()
	if userTxn == nil {
		return true, nil
	}
	txnOp := userTxn
	if snapshot != nil && snapshot.TS != nil {
		txnOp = userTxn.CloneSnapshotOp(*snapshot.TS)
	}
	pu := getPu(ses.GetService())
	if pu == nil || pu.StorageEngine == nil {
		return true, nil
	}
	dbMeta, dbErr := pu.StorageEngine.Database(catalogCtx, database, txnOp)
	if dbErr != nil {
		if moerr.IsMoErrCode(dbErr, moerr.OkExpectedEOB) ||
			moerr.IsMoErrCode(dbErr, moerr.ErrBadDB) {
			return false, nil
		}
		return false, dbErr
	}
	if dbMeta == nil || !dbMeta.IsSubscription(catalogCtx) {
		return false, nil
	}
	if candidateID != 0 && name != "" {
		if subMeta == nil || subMeta.DbName == "" {
			return false, nil
		}
		// Subscription relations are virtual in the subscriber's alias database;
		// validate candidateID against the authorized publication's source catalog.
		pubCtx := defines.AttachAccountId(catalogCtx, uint32(subMeta.AccountId))
		pubDB, pubErr := pu.StorageEngine.Database(pubCtx, subMeta.DbName, txnOp)
		if pubErr != nil {
			if moerr.IsMoErrCode(pubErr, moerr.OkExpectedEOB) ||
				moerr.IsMoErrCode(pubErr, moerr.ErrBadDB) {
				return false, nil
			}
			return false, pubErr
		}
		if pubDB == nil {
			return false, nil
		}
		rel, relErr := pubDB.Relation(pubCtx, name, nil)
		if relErr != nil {
			if moerr.IsMoErrCode(relErr, moerr.OkExpectedEOB) ||
				moerr.IsMoErrCode(relErr, moerr.ErrNoSuchTable) {
				return false, nil
			}
			return false, relErr
		}
		if rel == nil || rel.GetTableID(pubCtx) != candidateID {
			return false, nil
		}
	}
	return true, nil
}

func resolveCandidateLocalIdentity(
	catalogCtx context.Context,
	ses *Session,
	database, name string,
	candidateID uint64,
	snapshot *plan.Snapshot,
	expectedPhysicalID uint64,
) (uint64, uint64, bool, error) {
	if err := catalogCtx.Err(); err != nil {
		return 0, 0, false, err
	}
	if candidateID != 0 && candidateID == expectedPhysicalID {
		return candidateID, 0, true, nil
	}
	if ses == nil || database == "" || name == "" || ses.GetTxnHandler() == nil {
		if candidateID != 0 {
			return candidateID, 0, true, nil
		}
		return 0, 0, false, nil
	}
	userTxn := ses.GetTxnHandler().GetTxn()
	if userTxn == nil {
		if candidateID != 0 {
			return candidateID, 0, true, nil
		}
		return 0, 0, false, nil
	}
	txnOp := userTxn
	if snapshot != nil && snapshot.TS != nil {
		txnOp = userTxn.CloneSnapshotOp(*snapshot.TS)
	}
	pu := getPu(ses.GetService())
	if pu == nil || pu.StorageEngine == nil {
		if candidateID != 0 {
			return candidateID, 0, true, nil
		}
		return 0, 0, false, nil
	}
	dbMeta, dbErr := pu.StorageEngine.Database(catalogCtx, database, txnOp)
	if dbErr != nil {
		if moerr.IsMoErrCode(dbErr, moerr.OkExpectedEOB) ||
			moerr.IsMoErrCode(dbErr, moerr.ErrBadDB) {
			if candidateID != 0 {
				return candidateID, 0, true, nil
			}
			return 0, 0, false, nil
		}
		return 0, 0, false, dbErr
	}
	if dbMeta == nil || dbMeta.IsSubscription(catalogCtx) {
		if candidateID != 0 {
			return candidateID, 0, true, nil
		}
		return 0, 0, false, nil
	}
	rel, relErr := dbMeta.Relation(catalogCtx, name, nil)
	if relErr != nil {
		if moerr.IsMoErrCode(relErr, moerr.OkExpectedEOB) ||
			moerr.IsMoErrCode(relErr, moerr.ErrNoSuchTable) {
			if candidateID != 0 {
				return candidateID, 0, true, nil
			}
			return 0, 0, false, nil
		}
		return 0, 0, false, relErr
	}
	if rel == nil {
		if candidateID != 0 {
			return candidateID, 0, true, nil
		}
		return 0, 0, false, nil
	}
	relID := rel.GetTableID(catalogCtx)
	var logicalID uint64
	if def := rel.GetTableDef(catalogCtx); def != nil {
		logicalID = def.GetLogicalId()
	}
	if candidateID != 0 {
		if relID != candidateID {
			return candidateID, 0, true, nil
		}
		return candidateID, logicalID, true, nil
	}
	return relID, logicalID, true, nil
}

func isOwnUncommittedCandidate(ses *Session, snapshot *plan.Snapshot, relID uint64) bool {
	if snapshot != nil && snapshot.TS != nil {
		return false
	}
	if ses == nil || relID == 0 || ses.GetTxnHandler() == nil {
		return false
	}
	userTxn := ses.GetTxnHandler().GetTxn()
	if userTxn == nil {
		return false
	}
	ws, ok := userTxn.GetWorkspace().(client.TableCreationView)
	return ok && ws.IsTableCreatedInTxn(relID)
}

func admitUncommittedLocalRelation(
	catalogCtx context.Context,
	ses *Session,
	database, name string,
	candidateID uint64,
	snapshot *plan.Snapshot,
) (bool, error) {
	relID, _, found, err := resolveCandidateLocalIdentity(catalogCtx, ses, database, name, candidateID, snapshot, 0)
	if err != nil {
		return false, err
	}
	if !found || relID == 0 {
		return false, nil
	}
	if !isOwnUncommittedCandidate(ses, snapshot, relID) {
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

func admitQuerySurface(
	catalogCtx context.Context,
	ses *Session,
	database, name string,
	snapshot *plan.Snapshot,
) (ViewAdmissionOutcome, error) {
	if tenant := ses.GetTenantInfo(); tenant != nil && tenant.IsAdminRole() {
		return ViewAdmissionAdmitted, nil
	}
	if strings.EqualFold(database, "information_schema") {
		return ViewAdmissionAdmitted, nil
	}
	checkSelect := func(objType objectType, exactOnly bool) (bool, error) {
		alternatives := privilegeAlternatives(PrivilegeTypeSelect, false)
		entries := make([]privilegeEntry, 0, len(alternatives))
		for _, typ := range alternatives {
			entry := privilegeEntriesMap[typ]
			entry.privilegeEntryTyp = privilegeEntryTypeGeneral
			entry.objType = objType
			entry.databaseName = database
			entry.tableName = name
			entries = append(entries, entry)
		}
		priv := &privilege{
			objType:                 objType,
			entries:                 entries,
			exactRelationLevelsOnly: exactOnly,
		}
		allowed, _, err := determineUserHasPrivilegeSet(catalogCtx, ses, priv)
		return allowed, err
	}
	if allowed, err := checkSelect(objectTypeView, false); err != nil {
		return ViewAdmissionDenied, err
	} else if allowed {
		return ViewAdmissionAdmitted, nil
	}
	// Exact relation grants ("SELECT ON TABLE db.name") authorize both tables and views.
	if allowed, err := checkSelect(objectTypeTable, true); err != nil {
		return ViewAdmissionDenied, err
	} else if allowed {
		return ViewAdmissionAdmitted, nil
	}
	// Wildcard table-class grants (db.*, *.*) authorize ordinary tables only, never views.
	if allowed, err := checkSelect(objectTypeTable, false); err != nil {
		return ViewAdmissionDenied, err
	} else if !allowed {
		return ViewAdmissionDenied, moerr.NewInternalError(catalogCtx, "do not have privilege to execute the statement")
	}
	isView, err := isCatalogViewRelation(catalogCtx, ses, database, name, snapshot)
	if err != nil {
		return ViewAdmissionDenied, err
	}
	if isView {
		return ViewAdmissionDenied, moerr.NewInternalError(catalogCtx, "do not have privilege to execute the statement")
	}
	return ViewAdmissionAdmitted, nil
}

func isCatalogViewRelation(
	catalogCtx context.Context,
	ses *Session,
	database, name string,
	snapshot *plan.Snapshot,
) (bool, error) {
	if err := catalogCtx.Err(); err != nil {
		return false, err
	}
	if ses == nil || database == "" || name == "" || ses.GetTxnHandler() == nil {
		return false, nil
	}
	userTxn := ses.GetTxnHandler().GetTxn()
	if userTxn == nil {
		return false, nil
	}
	txnOp := userTxn
	if snapshot != nil && snapshot.TS != nil {
		txnOp = userTxn.CloneSnapshotOp(*snapshot.TS)
	}
	pu := getPu(ses.GetService())
	if pu == nil || pu.StorageEngine == nil {
		return false, nil
	}
	dbMeta, dbErr := pu.StorageEngine.Database(catalogCtx, database, txnOp)
	if dbErr != nil {
		if moerr.IsMoErrCode(dbErr, moerr.OkExpectedEOB) ||
			moerr.IsMoErrCode(dbErr, moerr.ErrBadDB) {
			return false, nil
		}
		return false, dbErr
	}
	if dbMeta == nil {
		return false, nil
	}
	relCtx := catalogCtx
	relDB := dbMeta
	if dbMeta.IsSubscription(catalogCtx) {
		covered, _, subMeta, subErr := checkSubscriptionShowCoverageWithMeta(catalogCtx, ses, database, name)
		if subErr != nil {
			return false, subErr
		}
		if !covered || subMeta == nil || subMeta.DbName == "" {
			return false, nil
		}
		relCtx = defines.AttachAccountId(catalogCtx, uint32(subMeta.AccountId))
		pubDB, pubErr := pu.StorageEngine.Database(relCtx, subMeta.DbName, txnOp)
		if pubErr != nil {
			if moerr.IsMoErrCode(pubErr, moerr.OkExpectedEOB) ||
				moerr.IsMoErrCode(pubErr, moerr.ErrBadDB) {
				return false, nil
			}
			return false, pubErr
		}
		if pubDB == nil {
			return false, nil
		}
		relDB = pubDB
	}
	rel, relErr := relDB.Relation(relCtx, name, nil)
	if relErr != nil {
		if moerr.IsMoErrCode(relErr, moerr.OkExpectedEOB) ||
			moerr.IsMoErrCode(relErr, moerr.ErrNoSuchTable) {
			return false, nil
		}
		return false, relErr
	}
	if rel == nil {
		return false, nil
	}
	def := rel.GetTableDef(relCtx)
	return def != nil && def.GetTableType() == catalog.SystemViewRel, nil
}
