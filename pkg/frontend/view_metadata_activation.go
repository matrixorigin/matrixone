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

	"go.uber.org/zap"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/defines"
	pbtxn "github.com/matrixorigin/matrixone/pkg/pb/txn"
	plan2 "github.com/matrixorigin/matrixone/pkg/sql/plan"
	"github.com/matrixorigin/matrixone/pkg/util/json"
	"github.com/matrixorigin/matrixone/pkg/util/metric/mometric"
	"github.com/matrixorigin/matrixone/pkg/util/sysview"
	"github.com/matrixorigin/matrixone/pkg/util/trace/impl/motrace"
)

const (
	viewMetadataActivationPageSize    = 64
	viewMetadataActivationMaxDefBytes = 16 << 20
)

func doAlterAccountViewMetadata(ctx context.Context, ses *Session, rawName, value string) (err error) {
	if ses == nil {
		return moerr.NewInternalError(ctx, "missing session for alter account view_metadata")
	}
	account := ses.GetTenantInfo()
	if account == nil || !account.IsSysTenant() || !account.IsAdminRole() {
		return moerr.NewInternalError(ctx, "only system administrator can alter account view_metadata")
	}
	if !strings.EqualFold(strings.TrimSpace(value), "DERIVED") {
		return moerr.NewInvalidInput(ctx, "VIEW_METADATA only supports 'DERIVED'")
	}
	if th := ses.GetTxnHandler(); th != nil && th.InMultiStmtTransactionMode() && th.InActiveTxn() {
		return moerr.NewInternalError(ctx, "ALTER ACCOUNT ... SET VIEW_METADATA cannot run inside an active explicit transaction")
	}
	targetName, err := normalizeName(ctx, rawName)
	if err != nil {
		return err
	}

	sysCtx := defines.AttachAccount(ctx, uint32(sysAccountID), uint32(rootID), uint32(moAdminRoleID))
	bh := ses.GetBackgroundExec(sysCtx, &BackgroundExecOption{internalExecution: true})
	if bh == nil {
		return moerr.NewInternalError(ctx, "missing background executor for alter account view_metadata")
	}
	defer bh.Close()
	if back, ok := bh.(*backExec); ok {
		// Use RC so that after blocking on the mo_account FOR UPDATE lock,
		// subsequent preflight scans of mo_tables observe the latest committed
		// state (including any restore/import that committed while waiting).
		back.backSes.GetTxnHandler().setSessionTxnIsolation(pbtxn.TxnIsolation_RC)
	}

	var targetAccountID uint64
	var committedCommitTS = ses.getLastCommitTS()

	err = func() (txnErr error) {
		if txnErr = bh.Exec(sysCtx, "begin;"); txnErr != nil {
			return txnErr
		}
		defer func() {
			txnErr = finishTxn(sysCtx, bh, txnErr)
			if txnErr == nil {
				if back, ok := bh.(*backExec); ok {
					ts := back.backSes.getLastCommitTS()
					if !ts.IsEmpty() {
						committedCommitTS = ts
					}
				}
			}
		}()

		lockSQL := fmt.Sprintf(
			"select account_id, account_name, view_metadata_version from mo_catalog.mo_account where account_name = '%s' for update",
			escapeSQLStringBody(targetName),
		)
		erArray, qErr := executeSQLInBackgroundSession(sysCtx, bh, lockSQL)
		if qErr != nil {
			return qErr
		}
		if !execResultArrayHasData(erArray) || erArray[0].GetRowCount() == 0 {
			return moerr.NewInternalErrorf(ctx, "account %s does not exist", targetName)
		}
		if erArray[0].GetRowCount() != 1 {
			return moerr.NewInternalErrorf(ctx, "unexpected account row count for %s", targetName)
		}
		idNull, qErr := erArray[0].ColumnIsNull(sysCtx, 0, 0)
		if qErr != nil {
			return qErr
		}
		nameNull, qErr := erArray[0].ColumnIsNull(sysCtx, 0, 1)
		if qErr != nil {
			return qErr
		}
		verNull, qErr := erArray[0].ColumnIsNull(sysCtx, 0, 2)
		if qErr != nil {
			return qErr
		}
		if idNull || nameNull || verNull {
			return moerr.NewInternalErrorf(ctx, "corrupted mo_account row for %s", targetName)
		}
		targetAccountID, qErr = erArray[0].GetUint64(sysCtx, 0, 0)
		if qErr != nil {
			return qErr
		}
		rowName, qErr := erArray[0].GetString(sysCtx, 0, 1)
		if qErr != nil {
			return qErr
		}
		if rowName != targetName {
			return moerr.NewInternalErrorf(ctx, "mo_account name mismatch: expected %s, got %s", targetName, rowName)
		}
		rawVersion, qErr := erArray[0].GetUint64(sysCtx, 0, 2)
		if qErr != nil {
			return qErr
		}
		mode, qErr := ParseViewMetadataVersion(rawVersion)
		if qErr != nil {
			return qErr
		}
		if mode == ViewMetadataModeDerived {
			return nil
		}

		// Lock-acquired view: scan the tenant's views by keyset pagination (64 IDs/page)
		// without retaining ASTs across pages or executing any view query.
		if preErr := preflightTenantViewsForDerivedMode(sysCtx, bh, targetAccountID); preErr != nil {
			return preErr
		}

		updateSQL := fmt.Sprintf(
			"update mo_catalog.mo_account set view_metadata_version = 1 where account_id = %d and view_metadata_version = 0",
			targetAccountID,
		)
		bh.ClearExecResultSet()
		if uErr := bh.Exec(sysCtx, updateSQL); uErr != nil {
			return uErr
		}
		return nil
	}()
	if err != nil {
		getLogger(ses.GetService()).Warn("alter account view_metadata failed",
			zap.String("operator", account.GetUser()),
			zap.String("targetAccount", targetName),
			zap.Uint64("targetAccountID", targetAccountID),
			zap.Error(err))
		return err
	}

	ses.updateLastCommitTS(committedCommitTS)
	getLogger(ses.GetService()).Info("alter account view_metadata succeeded",
		zap.String("operator", account.GetUser()),
		zap.String("targetAccount", targetName),
		zap.Uint64("targetAccountID", targetAccountID))
	return nil
}

func preflightTenantViewsForDerivedMode(ctx context.Context, bh BackgroundExec, accountID uint64) error {
	var lastRelID uint64
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		pageSQL := fmt.Sprintf(
			"select rel_id, reldatabase, relname, cast(coalesce(octet_length(viewdef), 0) as unsigned) from mo_catalog.mo_tables where account_id = %d and relkind = '%s' and rel_id > %d order by rel_id asc limit %d",
			accountID, catalog.SystemViewRel, lastRelID, viewMetadataActivationPageSize,
		)
		erArray, err := executeSQLInBackgroundSession(ctx, bh, pageSQL)
		if err != nil {
			return err
		}
		if !execResultArrayHasData(erArray) || erArray[0].GetRowCount() == 0 {
			return nil
		}
		rows := erArray[0].GetRowCount()
		for i := uint64(0); i < rows; i++ {
			relID, err := erArray[0].GetUint64(ctx, i, 0)
			if err != nil {
				return err
			}
			lastRelID = relID
			dbName, err := erArray[0].GetString(ctx, i, 1)
			if err != nil {
				return err
			}
			relName, err := erArray[0].GetString(ctx, i, 2)
			if err != nil {
				return err
			}
			defBytes, err := erArray[0].GetUint64(ctx, i, 3)
			if err != nil {
				return err
			}
			if defBytes > viewMetadataActivationMaxDefBytes {
				return plan2.ErrViewSchemaLimit
			}
			defSQL := fmt.Sprintf(
				"select viewdef from mo_catalog.mo_tables where account_id = %d and rel_id = %d",
				accountID, relID,
			)
			defArray, err := executeSQLInBackgroundSession(ctx, bh, defSQL)
			if err != nil {
				return err
			}
			if !execResultArrayHasData(defArray) || defArray[0].GetRowCount() == 0 {
				continue
			}
			createSQL, err := defArray[0].GetString(ctx, 0, 0)
			if err != nil {
				return err
			}
			if err := validatePersistedViewRowForDerivedMode(ctx, dbName, relName, createSQL); err != nil {
				return err
			}
		}
		if rows < viewMetadataActivationPageSize {
			return nil
		}
	}
}

func validatePersistedViewRowForDerivedMode(ctx context.Context, dbName, relName, createSQL string) error {
	if len(createSQL) > viewMetadataActivationMaxDefBytes {
		return plan2.ErrViewSchemaLimit
	}
	if strings.EqualFold(dbName, "information_schema") {
		stmt := createSQL
		var viewData plan2.ViewData
		if err := json.Unmarshal([]byte(createSQL), &viewData); err == nil && viewData.Stmt != "" {
			stmt = viewData.Stmt
		}
		if strings.EqualFold(relName, "columns") {
			if _, ok := sysview.ViewMetadataColumnsDDL(stmt); !ok {
				return moerr.NewNotSupported(ctx, "unsupported information_schema.COLUMNS system template for derived view metadata")
			}
			return nil
		}
		if sysview.IsTrustedInformationSchemaViewName(relName) {
			if strings.TrimSpace(stmt) == "" {
				return moerr.NewNotSupportedf(ctx, "system view %s.%s has empty definition", dbName, relName)
			}
			if !sysview.IsTrustedInformationSchemaViewDefinition(relName, stmt) {
				return moerr.NewNotSupportedf(ctx, "unsupported system view %s.%s template for derived view metadata", dbName, relName)
			}
			return nil
		}
	} else if isKnownSystemMetadataDatabase(dbName, 0) {
		stmt := createSQL
		var viewData plan2.ViewData
		if err := json.Unmarshal([]byte(createSQL), &viewData); err == nil && viewData.Stmt != "" {
			stmt = viewData.Stmt
		}
		if strings.TrimSpace(stmt) == "" {
			return moerr.NewNotSupportedf(ctx, "system view %s.%s has empty definition", dbName, relName)
		}
		if !isTrustedSystemMetadataViewDefinition(ctx, dbName, relName, stmt) {
			return moerr.NewNotSupportedf(ctx, "unsupported system view %s.%s template for derived view metadata", dbName, relName)
		}
		return nil
	}
	return plan2.ValidateViewDefinitionForDerivedMode(ctx, dbName, relName, createSQL)
}

func isTrustedSystemMetadataViewDefinition(ctx context.Context, dbName, relName, definition string) bool {
	key := strings.ToLower(relName)
	switch strings.ToLower(dbName) {
	case "mo_catalog":
		trusted := map[string]string{
			"mo_sessions":       MoCatalogMoSessionsDDL,
			"mo_configurations": MoCatalogMoConfigurationsDDL,
			"mo_locks":          MoCatalogMoLocksDDL,
			"mo_variables":      MoCatalogMoVariablesDDL,
			"mo_transactions":   MoCatalogMoTransactionsDDL,
			"mo_cache":          MoCatalogMoCacheDDL,
		}
		expected, ok := trusted[key]
		return ok && sysview.InformationSchemaViewDefinitionMatches(definition, expected)
	case "system":
		expected, ok := motrace.TrustedSystemViewDefinitions(ctx)[key]
		return ok && sysview.InformationSchemaViewDefinitionMatches(definition, expected)
	case "system_metrics":
		expected, ok := mometric.TrustedMetricViewDefinitions(ctx)[key]
		return ok && sysview.InformationSchemaViewDefinitionMatches(definition, expected)
	default:
		return false
	}
}

func isKnownSystemMetadataDatabase(database string, _ uint64) bool {
	switch strings.ToLower(database) {
	case "information_schema", "mo_catalog", "mysql", "system", "system_metrics", "mo_task", "mo_debug":
		return true
	default:
		return false
	}
}

func escapeSQLStringBody(s string) string {
	s = strings.ReplaceAll(s, `\`, `\\`)
	return strings.ReplaceAll(s, `'`, `''`)
}

// readHistoricalAccountViewMetadataVersion reads the source account's committed
// view_metadata_version at snapshotTs. Only a confirmed missing column on an
// older catalog schema projects 0 (Compat); catalog/RPC errors always fail.
func readHistoricalAccountViewMetadataVersion(
	ctx context.Context,
	bh BackgroundExec,
	ts int64,
	accountName string,
) (ViewMetadataMode, error) {
	if bh == nil {
		return ViewMetadataModeUnset, moerr.NewInternalError(ctx, "missing background executor for historical account view_metadata_version")
	}
	sysCtx := defines.AttachAccountId(ctx, catalog.System_Account)
	colSQL := fmt.Sprintf(
		"select 1 from mo_catalog.mo_columns {MO_TS = %d} where att_database = 'mo_catalog' and att_relname = 'mo_account' and attname = 'view_metadata_version' limit 1",
		ts,
	)
	erArray, err := executeSQLInBackgroundSession(sysCtx, bh, colSQL)
	if err != nil {
		return ViewMetadataModeUnset, err
	}
	if !execResultArrayHasData(erArray) || erArray[0].GetRowCount() == 0 {
		return ViewMetadataModeCompat, nil
	}

	valSQL := fmt.Sprintf(
		"select view_metadata_version from mo_catalog.mo_account {MO_TS = %d} where account_name = '%s'",
		ts, escapeSQLStringBody(accountName),
	)
	valRes, err := executeSQLInBackgroundSession(sysCtx, bh, valSQL)
	if err != nil {
		return ViewMetadataModeUnset, err
	}
	if !execResultArrayHasData(valRes) || valRes[0].GetRowCount() == 0 {
		return ViewMetadataModeUnset, moerr.NewInternalErrorf(ctx, "missing historical mo_account row for %s", accountName)
	}
	isNull, err := valRes[0].ColumnIsNull(sysCtx, 0, 0)
	if err != nil {
		return ViewMetadataModeUnset, err
	}
	if isNull {
		return ViewMetadataModeUnset, moerr.NewInternalErrorf(ctx, "null historical view_metadata_version for %s", accountName)
	}
	raw, err := valRes[0].GetUint64(sysCtx, 0, 0)
	if err != nil {
		return ViewMetadataModeUnset, err
	}
	return ParseViewMetadataVersion(raw)
}

// validateRestoredViewsForTargetAccountMode serializes with concurrent
// ALTER ACCOUNT ... SET VIEW_METADATA = 'DERIVED' via the target mo_account
// row lock (after any restore lifecycle lock) and rejects legacy View
// definitions before a restore to a DERIVED target publishes them.
func validateRestoredViewsForTargetAccountMode(
	ctx context.Context,
	bh BackgroundExec,
	toAccountID uint32,
	viewMap map[string]*tableInfo,
) error {
	if bh == nil || len(viewMap) == 0 {
		return nil
	}
	sysCtx := defines.AttachAccountId(ctx, catalog.System_Account)
	lockSQL := fmt.Sprintf(
		"select view_metadata_version from mo_catalog.mo_account where account_id = %d for update",
		toAccountID,
	)
	erArray, err := executeSQLInBackgroundSession(sysCtx, bh, lockSQL)
	if err != nil {
		return err
	}
	if !execResultArrayHasData(erArray) || erArray[0].GetRowCount() == 0 {
		return moerr.NewInternalErrorf(ctx, "missing target account %d during view restore validation", toAccountID)
	}
	isNull, err := erArray[0].ColumnIsNull(sysCtx, 0, 0)
	if err != nil {
		return err
	}
	if isNull {
		return moerr.NewInternalErrorf(ctx, "null view_metadata_version for target account %d", toAccountID)
	}
	raw, err := erArray[0].GetUint64(sysCtx, 0, 0)
	if err != nil {
		return err
	}
	mode, err := ParseViewMetadataVersion(raw)
	if err != nil {
		return err
	}
	if mode != ViewMetadataModeDerived {
		return nil
	}

	for _, tblInfo := range viewMap {
		if tblInfo == nil || tblInfo.unservable {
			continue
		}
		if isKnownSystemMetadataDatabase(tblInfo.dbName, uint64(toAccountID)) &&
			!(strings.EqualFold(tblInfo.dbName, "information_schema") && strings.EqualFold(tblInfo.tblName, "columns")) {
			continue
		}
		sql := fmt.Sprintf(
			"select viewdef from mo_catalog.mo_tables where account_id = %d and reldatabase = '%s' and relname = '%s' and relkind = '%s' limit 1",
			toAccountID,
			escapeSQLStringBody(tblInfo.dbName),
			escapeSQLStringBody(tblInfo.tblName),
			catalog.SystemViewRel,
		)
		res, qErr := executeSQLInBackgroundSession(sysCtx, bh, sql)
		if qErr != nil {
			return qErr
		}
		if !execResultArrayHasData(res) || res[0].GetRowCount() == 0 {
			continue
		}
		createSQL, qErr := res[0].GetString(sysCtx, 0, 0)
		if qErr != nil {
			return qErr
		}
		if vErr := validatePersistedViewRowForDerivedMode(ctx, tblInfo.dbName, tblInfo.tblName, createSQL); vErr != nil {
			return vErr
		}
	}
	return nil
}

// applyRestoredAccountViewMetadataVersion preserves an existing target's mode
// (never downgrading 1 -> 0) and restores a newly created account's committed
// DERIVED mode only after all restored views pass derived-mode preflight.
func applyRestoredAccountViewMetadataVersion(
	ctx context.Context,
	bh BackgroundExec,
	toAccountID uint64,
	sourceMode ViewMetadataMode,
	isNewAccount bool,
) error {
	if bh == nil || !isNewAccount || sourceMode != ViewMetadataModeDerived {
		return nil
	}
	sysCtx := defines.AttachAccountId(ctx, catalog.System_Account)
	lockSQL := fmt.Sprintf(
		"select view_metadata_version from mo_catalog.mo_account where account_id = %d for update",
		toAccountID,
	)
	if _, err := executeSQLInBackgroundSession(sysCtx, bh, lockSQL); err != nil {
		return err
	}
	if err := preflightTenantViewsForDerivedMode(sysCtx, bh, toAccountID); err != nil {
		return err
	}
	updateSQL := fmt.Sprintf(
		"update mo_catalog.mo_account set view_metadata_version = 1 where account_id = %d",
		toAccountID,
	)
	bh.ClearExecResultSet()
	return bh.Exec(sysCtx, updateSQL)
}
