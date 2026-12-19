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
	"strconv"
	"strings"

	"github.com/matrixorigin/matrixone/pkg/udf/udferr"
	"github.com/matrixorigin/matrixone/pkg/util/errutil"
	"github.com/matrixorigin/matrixone/pkg/util/json"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/pubsub"
	"github.com/matrixorigin/matrixone/pkg/defines"
	icebergsql "github.com/matrixorigin/matrixone/pkg/sql/iceberg"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect/mysql"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function"
	"github.com/matrixorigin/matrixone/pkg/udf"
	pythonudf "github.com/matrixorigin/matrixone/pkg/udf/python"
	"github.com/matrixorigin/matrixone/pkg/util/fault"
)

type systemCatalogRestorePolicy uint8

// Account restore copies the CDC catalogs but not their mo_task daemon records.
// Reject restore points containing tasks rather than silently leaving catalog
// rows without a running replication task. A pre-upgrade system snapshot can
// also replace the current CDC watermark table with an incompatible schema.
func preflightHistoricalCDCAccountRestore(ctx context.Context, bh BackgroundExec, ts int64, sourceAccount uint32) error {
	sysCtx := defines.AttachAccountId(ctx, catalog.System_Account)
	if sourceAccount == catalog.System_Account {
		query := fmt.Sprintf("select attname from mo_catalog.mo_columns {MO_TS = %d} where account_id = 0 and att_database = 'mo_catalog' and att_relname = 'mo_cdc_watermark' and attname in ('source_table_id','owner_generation','pending_source_table_id','target_identity')", ts)
		rows, err := getStringColsList(sysCtx, bh, query, 0)
		if err != nil {
			return err
		}
		columns := make(map[string]bool, len(rows))
		for _, row := range rows {
			columns[row[0]] = true
		}
		for _, name := range []string{"source_table_id", "owner_generation", "pending_source_table_id", "target_identity"} {
			if !columns[name] {
				return moerr.NewNotSupported(ctx, "historical system account restore would replace the CDC watermark catalog with an incompatible schema")
			}
		}
	}

	// CDC tasks are stored in the shared system catalog. A system restore
	// replaces the whole catalog, while a tenant restore concerns only its own tasks.
	query := fmt.Sprintf("select '1' from mo_catalog.mo_cdc_task {MO_TS = %d}", ts)
	if sourceAccount != catalog.System_Account {
		query += fmt.Sprintf(" where account_id = %d", sourceAccount)
	}
	query += " limit 1"
	rows, err := getStringColsList(sysCtx, bh, query, 0)
	if err != nil {
		if moerr.IsMoErrCode(err, moerr.ErrNoSuchTable) {
			return nil
		}
		return err
	}
	if len(rows) > 0 {
		return moerr.NewNotSupported(ctx, "account restore with CDC tasks at the restore point is not supported; choose a restore point without CDC tasks")
	}
	return nil
}

func preflightRestoreAccountMetadata(ctx context.Context, bh BackgroundExec, ts int64, sourceAccount, targetAccount uint32, targetExists bool) error {
	if err := preflightHistoricalCDCAccountRestore(ctx, bh, ts, sourceAccount); err != nil {
		return err
	}
	return preflightIcebergAccountRestore(ctx, bh, ts, sourceAccount, targetAccount, targetExists)
}

// Whole-account restore recreates object identities, while Iceberg metadata is
// otherwise cloned verbatim. Reject only histories whose identities cannot be
// preserved; do this before account creation, deletion, or object mutation.
func preflightIcebergAccountRestore(ctx context.Context, bh BackgroundExec, ts int64, sourceAccount, targetAccount uint32, targetExists bool) error {
	sameAccount := targetExists && sourceAccount == targetAccount
	tables := []string{icebergsql.TableCatalogs, icebergsql.TablePrincipalMap, icebergsql.TableResidencyPolicy,
		icebergsql.TableTables, icebergsql.TableRefs, icebergsql.TablePublishJobs, icebergsql.TableOrphanFiles, icebergsql.TableMaintenanceJobs}
	names := make([]string, len(tables))
	for i, name := range tables {
		names[i] = quoteSQLStringLiteral(name)
	}
	sourceCtx := defines.AttachAccountId(ctx, sourceAccount)
	query := fmt.Sprintf("select relname from mo_catalog.mo_tables {MO_TS = %d} where account_id = %d and reldatabase = 'mo_catalog' and relname in (%s)", ts, sourceAccount, strings.Join(names, ","))
	present, err := getStringColsList(sourceCtx, bh, query, 0)
	if err != nil {
		return err
	}
	historical := make(map[string]bool, len(present))
	for _, row := range present {
		table := row[0]
		historical[table] = true
		// Only names returned by the constant allowlist above can reach the SQL.
		query = fmt.Sprintf("select '1' from %s {MO_TS = %d}", qualifiedTableName(moCatalog, table), ts)
		if sameAccount && table == icebergsql.TableCatalogs {
			query += fmt.Sprintf(" where account_id <> %d", sourceAccount)
		}
		query += " limit 1"
		rows, err := getStringColsList(sourceCtx, bh, query, 0)
		if err != nil {
			return err
		}
		if len(rows) != 0 {
			return moerr.NewNotSupportedf(ctx, "account restore cannot safely rebind historical Iceberg metadata in %s for account %d", table, sourceAccount)
		}
	}
	// Tables absent from the source are not replaced by catalog restore. Reject
	// existing target metadata that would otherwise survive an older snapshot.
	if targetExists {
		targetCtx := defines.AttachAccountId(ctx, targetAccount)
		for _, table := range tables {
			if historical[table] {
				continue
			}
			query = fmt.Sprintf("select '1' from %s limit 1", qualifiedTableName(moCatalog, table))
			rows, err := getStringColsList(targetCtx, bh, query, 0)
			if err != nil {
				return err
			}
			if len(rows) != 0 {
				return moerr.NewNotSupportedf(ctx, "account restore cannot preserve current Iceberg metadata in %s absent from the historical snapshot", table)
			}
		}
	}
	return nil
}

// Partial restore recreates a database or table. Iceberg external mappings are
// skipped by the generic restore and must not be silently lost or overwritten.
func preflightIcebergPartialRestore(ctx context.Context, bh BackgroundExec, ts int64, account uint32, database, table string) error {
	accountCtx := defines.AttachAccountId(ctx, account)
	for _, historical := range []bool{true, false} {
		snapshot := ""
		if historical {
			snapshot = fmt.Sprintf(" {MO_TS = %d}", ts)
		}
		query := fmt.Sprintf("select relname, rel_createsql from mo_catalog.mo_tables%s where account_id = %d and reldatabase = %s and relkind = %s", snapshot, account, quoteSQLStringLiteral(database), quoteSQLStringLiteral(catalog.SystemExternalRel))
		if table != "" {
			query += " and relname = " + quoteSQLStringLiteral(table)
		}
		rows, err := getStringColsList(accountCtx, bh, query, 0, 1)
		if err != nil {
			return err
		}
		for _, row := range rows {
			_, iceberg, err := icebergsql.ParseCreateSQLEnvelope(ctx, row[1])
			if err != nil {
				return err
			}
			if iceberg {
				return moerr.NewNotSupportedf(ctx, "restore cannot safely restore or replace Iceberg table %s.%s", database, row[0])
			}
		}
	}
	return nil
}

func restoreTargetAccountID(ctx context.Context, bh BackgroundExec, targetName string) (uint32, bool, error) {
	systemCtx := defines.AttachAccountId(ctx, catalog.System_Account)
	query := "select cast(account_id as varchar(20)) from mo_catalog.mo_account where account_name = " + quoteSQLStringLiteral(targetName)
	rows, err := getStringColsList(systemCtx, bh, query, 0)
	if err != nil {
		return 0, false, err
	}
	if len(rows) == 0 {
		return 0, false, nil
	}
	if len(rows) != 1 {
		return 0, false, moerr.NewInternalErrorNoCtx("duplicate restore target account")
	}
	id, err := strconv.ParseUint(rows[0][0], 10, 32)
	if err != nil {
		return 0, false, err
	}
	return uint32(id), true, nil
}

// Repair runtime-required schema additions in the same transaction as the
// historical clone. Restoring an older schema does not rerun tenant upgrades.
func repairRestoredIcebergCatalogSchema(ctx context.Context, bh BackgroundExec, table *tableInfo) error {
	if table.dbName != moCatalog {
		return nil
	}
	switch table.tblName {
	case icebergsql.TableCatalogs:
		return ensureRestoredIcebergAllocator(ctx, bh)
	case icebergsql.TablePublishJobs:
		return ensureRestoredIcebergPublishAdmissionToken(ctx, bh)
	default:
		return nil
	}
}

func ensureRestoredIcebergPublishAdmissionToken(ctx context.Context, bh BackgroundExec) error {
	account, err := defines.GetAccountId(ctx)
	if err != nil {
		return err
	}
	query := fmt.Sprintf("select attname from mo_catalog.mo_columns where account_id = %d and att_database = 'mo_catalog' and att_relname = '%s' and attname = 'admission_token'", account, icebergsql.TablePublishJobs)
	rows, err := getStringColsList(ctx, bh, query, 0)
	if err != nil || len(rows) != 0 {
		return err
	}
	internalCtx := context.WithValue(ctx, defines.InternalExecutorKey{}, true)
	return bh.Exec(internalCtx, "alter table mo_catalog."+icebergsql.TablePublishJobs+" add column admission_token varchar(36)")
}

// A historical clone may predate the index required by the running Iceberg
// catalog. Repair it without rewriting historical IDs.
func ensureRestoredIcebergAllocator(ctx context.Context, bh BackgroundExec) error {
	rows, err := getStringColsList(ctx, bh, "show create table mo_catalog.mo_iceberg_catalogs", 1)
	if err != nil {
		return err
	}
	if len(rows) != 1 {
		return moerr.NewInternalErrorNoCtx("missing Iceberg catalog definition after restore")
	}
	statements, err := mysql.Parse(ctx, rows[0][0], 1)
	if err != nil {
		return err
	}
	defer func() {
		for _, stmt := range statements {
			stmt.Free()
		}
	}()
	if len(statements) != 1 {
		return moerr.NewInternalErrorNoCtx("invalid Iceberg catalog definition after restore")
	}
	definition, ok := statements[0].(*tree.CreateTable)
	if !ok {
		return moerr.NewInternalErrorNoCtx("invalid Iceberg catalog definition after restore")
	}
	for _, def := range definition.Defs {
		switch index := def.(type) {
		case *tree.Index:
			if !strings.EqualFold(index.Name, "catalog_id_allocator") {
				continue
			}
			if (index.KeyType != tree.INDEX_TYPE_INVALID && index.KeyType != tree.INDEX_TYPE_BTREE) || len(index.KeyParts) != 1 || index.KeyParts[0] == nil || index.KeyParts[0].ColName == nil || index.KeyParts[0].Expr != nil || index.KeyParts[0].Length != 0 || index.KeyParts[0].Direction == tree.Descending || !strings.EqualFold(index.KeyParts[0].ColName.ColName(), "catalog_id") {
				return moerr.NewInvalidStateNoCtxf("unexpected Iceberg catalog_id_allocator definition")
			}
			return nil
		case *tree.UniqueIndex:
			if strings.EqualFold(index.GetIndexName(), "catalog_id_allocator") {
				return moerr.NewInvalidStateNoCtxf("unexpected Iceberg catalog_id_allocator definition")
			}
		}
	}
	internalCtx := context.WithValue(ctx, defines.InternalExecutorKey{}, true)
	return bh.Exec(internalCtx, "create index catalog_id_allocator on mo_catalog.mo_iceberg_catalogs(catalog_id)")
}

const (
	// systemCatalogRestoreSkip means that DDL or another subsystem owns the
	// target state, so snapshot restore must not copy the historical table.
	systemCatalogRestoreSkip systemCatalogRestorePolicy = iota
	// systemCatalogRestoreCopy is safe only for catalog rows whose identifiers
	// retain their meaning in the target account.
	systemCatalogRestoreCopy
	// systemCatalogRestoreRebuild skips the generic table copy and lets the table
	// owner rebuild its rows after every referenced object is restored.
	systemCatalogRestoreRebuild
)

func (policy systemCatalogRestorePolicy) skipsBulkRestore() bool {
	return policy == systemCatalogRestoreSkip || policy == systemCatalogRestoreRebuild
}

type systemCatalogRestoreContext struct {
	ctx           context.Context
	sid           string
	bh            BackgroundExec
	snapshotTS    int64
	sourceAccount uint32
	targetAccount uint32
}

// catalogRestoreAccountPair preserves the source identity used for historical
// reads and the target identity used for reconstructed catalog rows.
type catalogRestoreAccountPair struct {
	sourceAccount uint32
	targetAccount uint32
}

type systemCatalogPostRestoreHandler struct {
	tableName string
	handler   func(*systemCatalogRestoreContext) error
}

// The slice is deliberately ordered. To add another identity-bearing catalog:
//
//  1. mark it systemCatalogRestoreRebuild in the policy table;
//  2. register its owner-specific handler here, after any catalog it consumes;
//  3. test both its ID semantics and every account-restore entry point.
//
// The runtime policy/handler cross-check below makes a half-registered catalog
// fail before any target catalog rows are rewritten.
var systemCatalogPostRestoreHandlers = []systemCatalogPostRestoreHandler{
	{tableName: "mo_role_grant", handler: restoreRoleGrantsAfterObjects},
	{tableName: "mo_role_privs", handler: restoreRolePrivilegesAfterObjects},
}

const rolePrivilegeRestoreInsertBatchSize = 256

const userDefinedFunctionCatalogColumns = `function_id, active_revision, namespace_version, name, owner, args, arg_types, canonical_input_descriptor, return_descriptor, signature_key_schema_version, signature_fingerprint, retType, body, language, db, definer, modified_time, created_time, type, security_type, comment, character_set_client, collation_connection, database_collation, sql_mode`

const userDefinedFunctionCatalogSourceColumns = `function_id, active_revision, namespace_version, name, owner, args, ` +
	catalog.UserDefinedFunctionArgumentTypesSQL + `, canonical_input_descriptor, return_descriptor, signature_key_schema_version, signature_fingerprint, retType, body, language, db, definer, modified_time, created_time, type, security_type, comment, character_set_client, collation_connection, database_collation, sql_mode`

// userDefinedFunctionCatalogRevisionSourceColumns preserves immutable heads
// from a snapshot that has the revision columns but predates the exact
// descriptor identity fields. Python rows from such a snapshot remain
// rejected by the current resolver because their identity metadata is absent;
// ordinary SQL rows retain their historical catalog behavior.
const userDefinedFunctionCatalogRevisionSourceColumns = `function_id, active_revision, namespace_version, name, owner, args, ` +
	catalog.UserDefinedFunctionArgumentTypesSQL + `, '', '', 0, '', retType, body, language, db, definer, modified_time, created_time, type, security_type, comment, character_set_client, collation_connection, database_collation, sql_mode`

// userDefinedFunctionCatalogLegacySourceColumns is used for snapshots whose
// historical table predates immutable revision heads. Such rows remain
// usable for existing SQL catalog behavior, while the new Python resolver
// rejects the zero revision and requires an explicit CREATE/replace.
const userDefinedFunctionCatalogLegacySourceColumns = `function_id, 0, 0, name, owner, args, ` +
	catalog.UserDefinedFunctionArgumentTypesSQL + `, '', '', 0, '', retType, body, language, db, definer, modified_time, created_time, type, security_type, comment, character_set_client, collation_connection, database_collation, sql_mode`

const functionRevisionCatalogColumns = `function_id, revision, namespace_version, name, args, arg_types, rettype, body, language, definition_schema_version, abi_contract, adapter_version, artifact_digest, environment_digest, sdk_version, null_policy, volatility, definition_fingerprint, created_time, security_type`

const storedProcedureCatalogColumns = `proc_id, name, creator, args, lang, body, sql_mode, db, definer, modified_time, created_time, type, security_type, comment, character_set_client, collation_connection, database_collation`

// The 4.1 routine catalogs do not have sql_mode. Use the 4.2 catalog default
// when projecting their rows into the current schema.
const legacyRoutineSQLMode = "PIPES_AS_CONCAT"

func isCurrentSchemaRoutineCatalog(tblInfo *tableInfo) bool {
	return isCurrentSchemaUserDefinedFunctionCatalog(tblInfo) ||
		(tblInfo != nil && tblInfo.dbName == moCatalog && tblInfo.tblName == "mo_stored_procedure")
}

// UDF projections additionally need the historical definition to distinguish
// revision heads/descriptors. Procedures only need the source sql_mode probe.
func isCurrentSchemaUserDefinedFunctionCatalog(tblInfo *tableInfo) bool {
	return tblInfo != nil && tblInfo.dbName == moCatalog && tblInfo.tblName == "mo_user_defined_function"
}

// isCurrentFunctionRevisionCatalog identifies the immutable shared revision
// catalog whose schema is owned by the running binary. A historical CREATE
// TABLE must never replace it: SQL and Python resolvers need every contract
// column to reject stale or partially restored definitions before execution.
func isCurrentFunctionRevisionCatalog(tblInfo *tableInfo) bool {
	return tblInfo != nil && tblInfo.dbName == moCatalog && tblInfo.tblName == "mo_function_revisions"
}

// historicalRoutineSQLModeExpression checks the source account at the same
// snapshot as the copied rows. An absent column is distinct from a failed
// metadata query: only the former uses the released 4.2 default.
func historicalRoutineSQLModeExpression(
	ctx context.Context,
	bh BackgroundExec,
	tableName, sourceSnapshot string,
	sourceAccount uint32,
) (string, error) {
	query := fmt.Sprintf("select attname from mo_catalog.mo_columns%s where account_id = %d and att_database = 'mo_catalog' and att_relname = %s and attname = 'sql_mode' limit 2",
		sourceSnapshot, sourceAccount, quoteSQLStringLiteral(tableName))
	rows, err := getStringColsList(defines.AttachAccountId(ctx, sourceAccount), bh, query, 0)
	if err != nil {
		return "", err
	}
	if len(rows) > 1 {
		return "", moerr.NewInvalidStateNoCtxf("duplicate historical sql_mode columns in %s", tableName)
	}
	if len(rows) == 0 {
		return quoteSQLStringLiteral(legacyRoutineSQLMode), nil
	}
	return "sql_mode", nil
}

// Restore routine rows into the running binary's schema. UDF arg_types is
// derived from historical args, as in the catalog migration.
func restoreRoutineCatalogWithCurrentSchema(
	ctx context.Context,
	bh BackgroundExec,
	catalogName string,
	sourceSnapshot string,
	sourceAccount uint32,
	targetAccount uint32,
	sourceCreateSQL string,
) error {
	mode, err := historicalRoutineSQLModeExpression(ctx, bh, catalogName, sourceSnapshot, sourceAccount)
	if err != nil {
		return err
	}
	ddl, targetColumns, sourceColumns, err := routineCatalogCopyColumns(catalogName, sourceCreateSQL, mode)
	if err != nil {
		return err
	}
	targetCtx := defines.AttachAccountId(ctx, targetAccount)
	tableName := qualifiedTableName(moCatalog, catalogName)
	if err := bh.Exec(targetCtx, dropTableIfExistsSQL(moCatalog, catalogName)); err != nil {
		return err
	}
	// The running binary owns this catalog schema, including historical widths.
	internalDDL := context.WithValue(targetCtx, defines.InternalExecutorKey{}, true)
	if err := bh.Exec(internalDDL, ddl); err != nil {
		return err
	}

	copySQL := fmt.Sprintf(
		"insert into %s (%s) select %s from %s%s",
		tableName,
		targetColumns,
		sourceColumns,
		tableName,
		sourceSnapshot,
	)
	if sourceAccount == targetAccount {
		return bh.Exec(targetCtx, copySQL)
	}
	return bh.ExecRestore(targetCtx, copySQL, sourceAccount, targetAccount)
}

// routineCatalogCopyColumns projects a historical routine catalog, described
// by its CREATE TABLE text or its column list, into the running binary's
// schema. mode is the source expression for sql_mode.
func routineCatalogCopyColumns(catalogName, sourceSchema, mode string) (ddl, targetColumns, sourceColumns string, err error) {
	switch catalogName {
	case "mo_user_defined_function":
		ddl = MoCatalogMoUserDefinedFunctionDDL
		targetColumns = userDefinedFunctionCatalogColumns
		sourceColumns = userDefinedFunctionCatalogLegacySourceColumns
		lowerCreateSQL := strings.ToLower(sourceSchema)
		if strings.Contains(lowerCreateSQL, "active_revision") && strings.Contains(lowerCreateSQL, "namespace_version") {
			sourceColumns = userDefinedFunctionCatalogRevisionSourceColumns
			if strings.Contains(lowerCreateSQL, "canonical_input_descriptor") &&
				strings.Contains(lowerCreateSQL, "return_descriptor") &&
				strings.Contains(lowerCreateSQL, "signature_key_schema_version") &&
				strings.Contains(lowerCreateSQL, "signature_fingerprint") {
				sourceColumns = userDefinedFunctionCatalogSourceColumns
			}
		}
		sourceColumns = strings.TrimSuffix(sourceColumns, "sql_mode") + mode
	case "mo_stored_procedure":
		ddl = MoCatalogMoStoredProcedureDDL
		targetColumns = storedProcedureCatalogColumns
		sourceColumns = strings.Replace(storedProcedureCatalogColumns, "sql_mode", mode, 1)
	default:
		return "", "", "", moerr.NewInvalidInputNoCtxf("unsupported routine catalog %q", catalogName)
	}
	return ddl, targetColumns, sourceColumns, nil
}

// Both passes use the existing restore transaction's stable catalog view.
// Revision history is not bounded by the distinct artifact publication budget.
const restoredFunctionRevisionPageSize = 128

// forEachRestoredFunctionRevisionIn pages the revisions whose function_id
// satisfies scope, a SQL predicate; an empty scope means every revision.
func forEachRestoredFunctionRevisionIn(ctx context.Context, bh BackgroundExec, scope, columns string, count int, visit func(int, []string) error) error {
	defer bh.ClearExecResultSet()
	indices := make([]uint64, count)
	for i := range indices {
		indices[i] = uint64(i)
	}
	var lastFunction, lastRevision uint64
	rowIndex := 0
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		where := ""
		if rowIndex != 0 {
			where = fmt.Sprintf(" where function_id > %d or (function_id = %d and revision > %d)", lastFunction, lastFunction, lastRevision)
		}
		if scope != "" {
			if where == "" {
				where = " where " + scope
			} else {
				where = " where " + scope + " and (" + strings.TrimPrefix(where, " where ") + ")"
			}
		}
		query := fmt.Sprintf("select %s from mo_catalog.mo_function_revisions%s order by function_id, revision limit %d;", columns, where, restoredFunctionRevisionPageSize)
		rows, err := getStringColsList(ctx, bh, query, indices...)
		if err != nil {
			return errutil.Wrapf(err, "UNSUPPORTED_ROUTINE_VERSION: restored revision catalog cannot be validated")
		}
		for _, row := range rows {
			if err := visit(rowIndex, row); err != nil {
				return err
			}
			functionID, e1 := strconv.ParseUint(row[0], 10, 64)
			revision, e2 := strconv.ParseUint(row[1], 10, 64)
			if e1 != nil || e2 != nil || functionID == 0 || revision == 0 || functionID < lastFunction || (functionID == lastFunction && revision <= lastRevision) {
				return udferr.Newf("UNSUPPORTED_ROUTINE_VERSION: restored revision cursor is invalid or not increasing")
			}
			lastFunction, lastRevision = functionID, revision
			rowIndex++
		}
		if len(rows) < restoredFunctionRevisionPageSize {
			return nil
		}
	}
}

// validateRestoredFunctionRevisionCatalog validates the shared immutable
// revision table. Each language owns a distinct typed implementation contract;
// accepting a SQL row as Python (or vice versa) would make restore fail for a
// valid mixed catalog or publish a row that the resolver cannot execute.
func validateRestoredFunctionRevisionCatalog(
	ctx context.Context,
	bh BackgroundExec,
	targetCtx context.Context,
) error {
	return validateRestoredFunctionRevisions(ctx, bh, targetCtx, "")
}

func validateRestoredFunctionRevisions(
	ctx context.Context,
	bh BackgroundExec,
	targetCtx context.Context,
	scope string,
) error {
	return forEachRestoredFunctionRevisionIn(targetCtx, bh, scope, functionRevisionCatalogColumns, 20, func(rowIndex int, row []string) error {
		if len(row) != 20 {
			return udferr.Newf("UNSUPPORTED_ROUTINE_VERSION: restored Python revision row %d has %d columns", rowIndex, len(row))
		}
		functionID, err := strconv.ParseUint(row[0], 10, 64)
		if err != nil || functionID == 0 {
			return udferr.Newf("UNSUPPORTED_ROUTINE_VERSION: restored Python revision row %d has an invalid function identity", rowIndex)
		}
		revision, err := strconv.ParseUint(row[1], 10, 64)
		if err != nil || revision == 0 {
			return udferr.Newf("UNSUPPORTED_ROUTINE_VERSION: restored Python function %d has an invalid revision", functionID)
		}
		namespace, err := strconv.ParseUint(row[2], 10, 64)
		if err != nil || namespace == 0 {
			return udferr.Newf("UNSUPPORTED_ROUTINE_VERSION: restored Python function %d has an invalid namespace version", functionID)
		}
		definitionSchema, err := strconv.Atoi(row[9])
		if err != nil {
			return udferr.Newf("UNSUPPORTED_ROUTINE_VERSION: restored function %d revision %d has an invalid definition schema", functionID, revision)
		}
		if inProcessRoutineLanguage(row[8]) {
			if err := validateRestoredSQLFunctionRevision(functionID, revision, row, definitionSchema); err != nil {
				return err
			}
			return nil
		}
		if row[8] != udf.LanguagePython ||
			definitionSchema != udf.PythonDefinitionSchemaVersion ||
			row[10] != udf.PythonABIContract ||
			row[11] != udf.PythonAdapterVersion ||
			row[14] != udf.PythonSDKVersion ||
			!strings.EqualFold(row[16], "VOLATILE") ||
			!strings.EqualFold(row[19], "INVOKER") {
			return udferr.Newf("UNSUPPORTED_ROUTINE_VERSION: restored function %d revision %d has an unsupported execution contract", functionID, revision)
		}

		body, err := function.DecodePythonRoutineBody(row[7])
		if err != nil {
			return errutil.Wrapf(err, "UNSUPPORTED_ROUTINE_VERSION: restored Python function %d revision %d body is invalid", functionID, revision)
		}
		if body.DefinitionSchemaVersion != definitionSchema ||
			body.ABIContract != row[10] ||
			body.AdapterVersion != row[11] ||
			body.ArtifactDigest != row[12] ||
			body.EnvironmentDigest != row[13] ||
			body.SDKVersion != row[14] ||
			body.NullPolicy != row[15] {
			return udferr.Newf("UNSUPPORTED_ROUTINE_VERSION: restored Python function %d revision %d metadata does not match its definition", functionID, revision)
		}
		fingerprint, err := function.PythonRoutineFingerprint(row[7])
		if err != nil || row[17] == "" || row[17] != fingerprint {
			return udferr.Newf("UNSUPPORTED_ROUTINE_VERSION: restored Python function %d revision %d fingerprint mismatch", functionID, revision)
		}
		// `args` retains the shared logical names while `arg_types` in the
		// current Python revision is the exact descriptor identity used for
		// overload selection. Validate both representations independently;
		// comparing arg_types with the logical OID list would reject every
		// current Python revision after restore.
		if _, err := userDefinedFunctionArgumentTypesFromJSON(row[4]); err != nil {
			return errutil.Wrapf(err, "UNSUPPORTED_ROUTINE_VERSION: restored Python function %d revision %d arguments are invalid", functionID, revision)
		}
		var args []*function.Arg
		if err := json.Unmarshal([]byte(row[4]), &args); err != nil {
			return errutil.Wrapf(err, "UNSUPPORTED_ROUTINE_VERSION: restored Python function %d revision %d arguments are invalid", functionID, revision)
		}
		routine := &function.Udf{
			Language:           udf.LanguagePython,
			Args:               args,
			RetType:            row[6],
			PythonArgTypes:     append([]function.PythonTypeDescriptor(nil), body.ArgTypes...),
			PythonReturnType:   &body.ReturnDescriptors()[0],
			PythonReturnValues: body.ReturnValues(),
		}
		if err := routine.ValidatePythonTypeContract(); err != nil {
			return errutil.Wrapf(err, "UNSUPPORTED_ROUTINE_VERSION: restored Python function %d revision %d type contract mismatch", functionID, revision)
		}
		if err := routine.ValidatePythonCatalogSignature(); err != nil {
			return errutil.Wrapf(err, "UNSUPPORTED_ROUTINE_VERSION: restored Python function %d revision %d catalog signature mismatch", functionID, revision)
		}
		expectedInput, _, _, err := function.PythonSignatureMetadata(body.ArgTypes, body.ReturnDescriptors())
		if err != nil || row[5] != expectedInput {
			return udferr.Newf("UNSUPPORTED_ROUTINE_VERSION: restored Python function %d revision %d argument descriptor mismatch", functionID, revision)
		}
		return nil
	})
}

// validateRestoredSQLFunctionRevision checks a restored SQL, Starlark, jq or aggregate
// revision row (the in-process revision contract).
func validateRestoredSQLFunctionRevision(functionID, revision uint64, row []string, definitionSchema int) error {
	language := row[8]
	expectedSchema, _ := udf.InProcessDefinitionSchemaVersion(language)
	if definitionSchema != expectedSchema ||
		row[10] != "" || row[11] != "" || row[12] != "" || row[13] != "" || row[14] != "" ||
		row[15] != function.InProcessNullPolicy(language, row[7]) || !strings.EqualFold(row[16], "VOLATILE") ||
		!strings.EqualFold(row[19], "DEFINER") {
		return udferr.Newf("UNSUPPORTED_ROUTINE_VERSION: restored %s function %d revision %d has an unsupported execution contract", language, functionID, revision)
	}
	logicalArgTypes, err := userDefinedFunctionArgumentTypesFromJSON(row[4])
	if err != nil || logicalArgTypes != row[5] {
		return udferr.Newf("UNSUPPORTED_ROUTINE_VERSION: restored %s function %d revision %d argument metadata is invalid", language, functionID, revision)
	}
	fingerprint, err := function.InProcessRoutineFingerprint(language, row[7], row[5], row[6])
	if err != nil || row[17] == "" || row[17] != fingerprint {
		return udferr.Newf("UNSUPPORTED_ROUTINE_VERSION: restored %s function %d revision %d fingerprint mismatch", language, functionID, revision)
	}
	return nil
}

// validateRestoredFunctionCatalogHeads checks the other half of the shared
// immutable publication. The revision validator proves each copied row is
// self-consistent; this check proves that the active head points at that exact
// row after restore.
func validateRestoredFunctionCatalogHeads(
	ctx context.Context,
	bh BackgroundExec,
	targetCtx context.Context,
) error {
	return validateRestoredFunctionHeads(ctx, bh, targetCtx, "")
}

func validateRestoredFunctionHeads(
	ctx context.Context,
	bh BackgroundExec,
	targetCtx context.Context,
	scope string,
) error {
	// Bound the head page before the join, and restrict the revision side to
	// the page's exact active keys. An outer LIMIT alone permits building an
	// unbounded hash table of revision bodies before any rows are returned.
	const pagePrefix = `with head_page as (
		select function_id, active_revision, namespace_version,
			canonical_input_descriptor, return_descriptor, signature_key_schema_version,
			signature_fingerprint, language, security_type
		from mo_catalog.mo_user_defined_function
		where lower(language) in ("python", "sql", "starlark", "jq", "aggregate", "callback")`
	const validatePage = `
		select cast(f.function_id as char), cast(f.active_revision as char), cast(f.namespace_version as char),
		cast(coalesce(r.revision, 0) as char), cast(coalesce(r.namespace_version, 0) as char),
		f.canonical_input_descriptor, f.return_descriptor,
		cast(f.signature_key_schema_version as char), f.signature_fingerprint,
		coalesce(r.arg_types, ''), coalesce(r.rettype, ''), coalesce(r.body, ''),
		lower(f.language), coalesce(r.definition_fingerprint, ''),
		coalesce(r.security_type, ''), coalesce(f.security_type, '')
		from head_page f
		left join (
			select function_id, revision, namespace_version, arg_types, rettype,
				body, definition_fingerprint, security_type
			from mo_catalog.mo_function_revisions
			where (function_id, revision) in (select function_id, active_revision from head_page)
		) r
			on r.function_id = f.function_id and r.revision = f.active_revision
			and r.namespace_version = f.namespace_version
		order by f.function_id;`
	defer bh.ClearExecResultSet()
	var lastFunction uint64
	var rowIndex int
	for {
		if err := targetCtx.Err(); err != nil {
			return err
		}
		query := pagePrefix
		if scope != "" {
			query += " and " + scope
		}
		if rowIndex != 0 {
			query += fmt.Sprintf(" and function_id > %d", lastFunction)
		}
		query += fmt.Sprintf(" order by function_id limit %d)", restoredFunctionRevisionPageSize) + validatePage
		rows, err := getStringColsList(targetCtx, bh, query, 0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15)
		if err != nil {
			return errutil.Wrapf(err, "UNSUPPORTED_ROUTINE_VERSION: restored routine catalog heads cannot be validated")
		}
		for _, row := range rows {
			if len(row) != 16 {
				return udferr.Newf("UNSUPPORTED_ROUTINE_VERSION: restored routine catalog head row %d has %d columns", rowIndex, len(row))
			}
			functionID, err := strconv.ParseUint(row[0], 10, 64)
			if err != nil || functionID <= lastFunction {
				return udferr.Newf("UNSUPPORTED_ROUTINE_VERSION: restored routine catalog head row %d has an invalid or non-increasing function identity", rowIndex)
			}
			lastFunction = functionID
			rowIndex++
			activeRevision, err := strconv.ParseUint(row[1], 10, 64)
			if err != nil {
				return udferr.Newf("UNSUPPORTED_ROUTINE_VERSION: restored routine function %d has an invalid active revision: %v", functionID, err)
			}
			namespaceVersion, err := strconv.ParseUint(row[2], 10, 64)
			if err != nil {
				return udferr.Newf("UNSUPPORTED_ROUTINE_VERSION: restored routine function %d has an invalid namespace version: %v", functionID, err)
			}
			language := strings.ToLower(row[12])
			if (language == udf.LanguageSQL || language == udf.LanguagePython) && activeRevision == 0 && namespaceVersion == 0 {
				// Legacy SQL rows predate the shared revision table and retain their
				// old execution path. Legacy Python demo rows are preserved as inert
				// catalog data as well: the current Python resolver has no execution
				// path for them and rejects them before user code, while DROP/CREATE
				// can replace the row explicitly. A current head is validated below.
				continue
			}
			if activeRevision == 0 {
				return udferr.Newf("UNSUPPORTED_ROUTINE_VERSION: restored %s function %d has no active immutable revision", language, functionID)
			}
			if namespaceVersion == 0 {
				return udferr.Newf("UNSUPPORTED_ROUTINE_VERSION: restored %s function %d has an invalid namespace version", language, functionID)
			}
			revision, err := strconv.ParseUint(row[3], 10, 64)
			if err != nil || revision != activeRevision {
				return udferr.Newf("UNSUPPORTED_ROUTINE_VERSION: restored %s function %d active revision does not exist", language, functionID)
			}
			revisionNamespace, err := strconv.ParseUint(row[4], 10, 64)
			if err != nil || revisionNamespace != namespaceVersion {
				return udferr.Newf("UNSUPPORTED_ROUTINE_VERSION: restored %s function %d head namespace does not match its revision", language, functionID)
			}
			if inProcessRoutineLanguage(language) {
				if row[10] == "" || row[11] == "" {
					return udferr.Newf("UNSUPPORTED_ROUTINE_VERSION: restored %s function %d has incomplete active revision", language, functionID)
				}
				if !strings.EqualFold(row[14], "DEFINER") || !strings.EqualFold(row[15], "DEFINER") {
					return udferr.Newf("UNSUPPORTED_ROUTINE_VERSION: restored %s function %d has inconsistent security contract", language, functionID)
				}
				expectedFingerprint, fingerprintErr := function.InProcessRoutineFingerprint(language, row[11], row[9], row[10])
				if fingerprintErr != nil || row[13] == "" || row[13] != expectedFingerprint {
					return udferr.Newf("UNSUPPORTED_ROUTINE_VERSION: restored %s function %d head fingerprint does not match its active revision", language, functionID)
				}
				continue
			}
			if language != udf.LanguagePython {
				return udferr.Newf("UNSUPPORTED_ROUTINE_VERSION: restored function %d has unsupported language %q", functionID, row[12])
			}
			if row[5] == "" || row[6] == "" || row[7] == "" || row[8] == "" || row[9] == "" || row[10] == "" || row[11] == "" || row[13] == "" ||
				!strings.EqualFold(row[14], "INVOKER") || !strings.EqualFold(row[15], "INVOKER") ||
				!strings.EqualFold(row[14], row[15]) {
				return udferr.Newf("UNSUPPORTED_ROUTINE_VERSION: restored Python function %d has incomplete head identity", functionID)
			}
			body, err := function.DecodePythonRoutineBody(row[11])
			if err != nil {
				return errutil.Wrapf(err, "UNSUPPORTED_ROUTINE_VERSION: restored Python function %d head body is invalid", functionID)
			}
			input, output, signature, err := function.PythonSignatureMetadata(body.ArgTypes, body.ReturnDescriptors())
			if err != nil {
				return errutil.Wrapf(err, "UNSUPPORTED_ROUTINE_VERSION: restored Python function %d head signature is invalid", functionID)
			}
			bodyFingerprint, fingerprintErr := function.PythonRoutineFingerprint(row[11])
			if fingerprintErr != nil || row[13] != bodyFingerprint ||
				row[5] != input || row[6] != output || row[7] != strconv.Itoa(udf.PythonSignatureKeySchemaVersion) || row[8] != signature || row[9] != input {
				return udferr.Newf("UNSUPPORTED_ROUTINE_VERSION: restored Python function %d head identity does not match its active revision", functionID)
			}
		}
		if len(rows) < restoredFunctionRevisionPageSize {
			return nil
		}
	}
}

// restoreFunctionRevisionCatalogWithCurrentSchema restores only a revision
// table that already carries the current immutable shared contract. Older/demo
// revision tables are intentionally left empty after the current table is
// created. Their rows cannot be losslessly interpreted by the new resolver, and
// the corresponding active head will be rejected until the function is
// explicitly recreated with the current DDL.
func restoreFunctionRevisionCatalogWithCurrentSchema(
	ctx context.Context,
	bh BackgroundExec,
	sourceSnapshot string,
	sourceAccount uint32,
	targetAccount uint32,
	sourceCreateSQL string,
) error {
	targetCtx := defines.AttachAccountId(ctx, targetAccount)
	tableName := qualifiedTableName(moCatalog, "mo_function_revisions")
	if err := bh.Exec(targetCtx, dropTableIfExistsSQL(moCatalog, "mo_function_revisions")); err != nil {
		return err
	}
	// This schema is owned by the running binary, just like the function head
	// table. Its historical VARCHAR widths require trusted catalog DDL admission.
	internalDDL := context.WithValue(targetCtx, defines.InternalExecutorKey{}, true)
	if err := bh.Exec(internalDDL, MoCatalogMoFunctionRevisionDDL); err != nil {
		return err
	}

	// Requiring every current column makes the refusal stable for all older
	// layouts. Checking the CREATE text also avoids querying a historical table
	// with columns that only exist in the target schema.
	lowerCreateSQL := strings.ToLower(sourceCreateSQL)
	for _, column := range strings.Split(functionRevisionCatalogColumns, ", ") {
		if !strings.Contains(lowerCreateSQL, strings.ToLower(column)) {
			return nil
		}
	}

	copySQL := fmt.Sprintf(
		"insert into %s (%s) select %s from %s%s",
		tableName,
		functionRevisionCatalogColumns,
		functionRevisionCatalogColumns,
		tableName,
		sourceSnapshot,
	)
	if sourceAccount == targetAccount {
		if err := bh.Exec(targetCtx, copySQL); err != nil {
			return err
		}
	} else if err := bh.ExecRestore(targetCtx, copySQL, sourceAccount, targetAccount); err != nil {
		return err
	}
	// A current revision table is executable metadata. Validate the copied
	// rows after the transport has completed so a backup/restore or cross
	// account path cannot publish a row whose body, logical catalog columns,
	// digest, or current ABI disagree. The resolver repeats this check at bind
	// time; restore must fail early as well, before a bad head can be reused.
	return validateRestoredFunctionRevisionCatalog(ctx, bh, targetCtx)
}

func restoreSystemCatalogsAfterObjects(
	ctx context.Context,
	sid string,
	bh BackgroundExec,
	snapshotTS int64,
	sourceAccount uint32,
	targetAccount uint32,
) error {
	if err := validateSystemCatalogRestoreHandlers(ctx); err != nil {
		return err
	}
	restoreCtx := &systemCatalogRestoreContext{
		ctx:           ctx,
		sid:           sid,
		bh:            bh,
		snapshotTS:    snapshotTS,
		sourceAccount: sourceAccount,
		targetAccount: targetAccount,
	}
	for _, entry := range systemCatalogPostRestoreHandlers {
		if err := entry.handler(restoreCtx); err != nil {
			return err
		}
	}
	if bh == nil {
		return nil
	}
	if err := validateRestoredFunctionCatalogHeads(
		ctx,
		bh,
		defines.AttachAccountId(ctx, targetAccount),
	); err != nil {
		return err
	}
	return publishRestoredPythonArtifacts(
		ctx,
		sid,
		bh,
		defines.AttachAccountId(ctx, targetAccount),
		targetAccount,
	)
}

// publishRestoredPythonArtifacts rebuilds the account-scoped immutable
// artifact objects after a catalog restore. Catalog rows and FileService
// objects are separate persistence domains; copying only the revision table
// would leave a syntactically valid head that cannot execute after restore.
// This runs after all catalog identity/head checks, uses the exact restored
// revision body, and publishes write-once objects before restore returns.
func publishRestoredPythonArtifacts(
	ctx context.Context,
	sid string,
	bh BackgroundExec,
	targetCtx context.Context,
	targetAccount uint32,
) error {
	return publishRestoredPythonArtifactsIn(ctx, sid, bh, targetCtx, targetAccount, "")
}

func publishRestoredPythonArtifactsIn(
	ctx context.Context,
	sid string,
	bh BackgroundExec,
	targetCtx context.Context,
	targetAccount uint32,
	scope string,
) error {
	var store pythonudf.ArtifactStore
	return forEachRestoredFunctionRevisionIn(targetCtx, bh, scope, "function_id, revision, language, artifact_digest, body", 5, func(rowIndex int, row []string) error {
		if row[2] != udf.LanguagePython {
			return nil
		}
		if store == nil {
			pu := getPuIfPresent(sid)
			if pu == nil || pu.FileService == nil {
				return moerr.NewNotSupportedNoCtx("Python artifact store is required to restore a current Python revision")
			}
			var err error
			store, err = pythonudf.NewFileArtifactStore(pu.FileService, pythonudf.DefaultMaxArtifactBytes)
			if err != nil {
				return err
			}
		}
		body, decodeErr := function.DecodePythonRoutineBody(row[4])
		if decodeErr != nil {
			return errutil.Wrapf(decodeErr, "UNSUPPORTED_ROUTINE_VERSION: restored Python artifact row %d is invalid", rowIndex)
		}
		if body.ArtifactDigest != row[3] {
			return udferr.Newf("UNSUPPORTED_ROUTINE_VERSION: restored Python artifact row %d digest does not match its revision", rowIndex)
		}
		if _, publishErr := store.Publish(ctx, uint64(targetAccount), body.Handler, body.Source); publishErr != nil {
			return publishErr
		}
		return nil
	})
}

func validateSystemCatalogRestoreHandlers(ctx context.Context) error {
	registered := make(map[string]struct{}, len(systemCatalogPostRestoreHandlers))
	for _, entry := range systemCatalogPostRestoreHandlers {
		if systemCatalogRestorePolicies[entry.tableName] != systemCatalogRestoreRebuild {
			return moerr.NewInternalErrorf(ctx, "catalog restore handler for %s has no rebuild policy", entry.tableName)
		}
		if _, exists := registered[entry.tableName]; exists {
			return moerr.NewInternalErrorf(ctx, "catalog restore rebuild for %s has multiple handlers", entry.tableName)
		}
		registered[entry.tableName] = struct{}{}
	}
	for tableName, policy := range systemCatalogRestorePolicies {
		if policy == systemCatalogRestoreRebuild {
			if _, ok := registered[tableName]; !ok {
				return moerr.NewInternalErrorf(ctx, "catalog restore rebuild for %s has no handler", tableName)
			}
		}
	}
	return nil
}

type catalogObjectName struct {
	database   string
	name       string
	objectType string
}

type catalogObjectIdentity struct {
	id uint64
	catalogObjectName
}

type catalogRestoreIdentityMap struct {
	databaseIDs map[uint64]uint64
	objectIDs   map[uint64]uint64
}

// catalogRestorePrincipalIdentityMap binds tenant-local identities from the
// historical account to the account reconstructed by restore. User and role
// IDs normally survive because their catalog tables are copied, but restore
// must not rely on that incidental equality when an account is re-created.
type catalogRestorePrincipalIdentityMap struct {
	userIDs map[uint32]uint32
	roleIDs map[uint32]uint32
}

type publicationRestoreIdentity struct {
	accountID uint32
	userID    uint32
	roleID    uint32
}

type rolePrivilegeRestoreRow struct {
	roleID          int64
	roleName        string
	objectType      string
	objectID        uint64
	privilegeID     int64
	privilegeName   string
	privilegeLevel  string
	operationUserID uint64
	grantedTime     string
	withGrantOption bool
}

// Restore rows into the current table so the current role-grant indexes remain
// available even when the snapshot predates their creation.
func restoreRoleGrantsAfterObjects(restoreCtx *systemCatalogRestoreContext) error {
	targetCtx := defines.AttachAccountId(restoreCtx.ctx, restoreCtx.targetAccount)
	if err := restoreCtx.bh.Exec(targetCtx, "delete from mo_catalog.mo_role_grant"); err != nil {
		return err
	}
	const columns = "granted_id,grantee_id,operation_role_id,operation_user_id,granted_time,with_grant_option"
	statement := fmt.Sprintf("insert into mo_catalog.mo_role_grant (%s) select %s from mo_catalog.mo_role_grant {MO_TS = %d}", columns, columns, restoreCtx.snapshotTS)
	if restoreCtx.sourceAccount != restoreCtx.targetAccount {
		return restoreCtx.bh.ExecRestore(targetCtx, statement, restoreCtx.sourceAccount, restoreCtx.targetAccount)
	}
	return restoreCtx.bh.Exec(targetCtx, statement)
}

func restoreRolePrivilegesAfterObjects(restoreCtx *systemCatalogRestoreContext) error {
	identityMap, err := loadCatalogRestoreIdentityMap(restoreCtx)
	if err != nil {
		return err
	}
	rows, err := loadRolePrivilegesAtSnapshot(restoreCtx)
	if err != nil {
		return err
	}

	kept := rows[:0]
	for _, row := range rows {
		newObjectID, found, remapErr := remapRolePrivilegeObjectID(row, identityMap)
		if remapErr != nil {
			return remapErr
		}
		if !found {
			// Some source objects (for example, subscription databases) are
			// deliberately omitted by bulk account restore. Their grants must be
			// omitted too; retaining the source ID could authorize an unrelated
			// target object after a future ID allocation.
			continue
		}
		row.objectID = newObjectID
		kept = append(kept, row)
	}

	targetCtx := defines.AttachAccountId(restoreCtx.ctx, restoreCtx.targetAccount)
	if err = restoreCtx.bh.Exec(targetCtx, "delete from mo_catalog.mo_role_privs"); err != nil {
		return err
	}
	return insertRolePrivilegeRestoreRows(targetCtx, restoreCtx.bh, kept)
}

func insertRolePrivilegeRestoreRows(ctx context.Context, bh BackgroundExec, rows []rolePrivilegeRestoreRow) error {
	insertPrefix := "insert into mo_catalog.mo_role_privs(" +
		"role_id,role_name,obj_type,obj_id,privilege_id,privilege_name," +
		"privilege_level,operation_user_id,granted_time,with_grant_option) values "
	for start := 0; start < len(rows); start += rolePrivilegeRestoreInsertBatchSize {
		end := min(start+rolePrivilegeRestoreInsertBatchSize, len(rows))
		values := make([]string, 0, end-start)
		for _, row := range rows[start:end] {
			values = append(values, fmt.Sprintf(
				"(%d,%s,%s,%d,%d,%s,%s,%d,%s,%t)",
				row.roleID,
				quoteSQLStringLiteral(row.roleName),
				quoteSQLStringLiteral(row.objectType),
				row.objectID,
				row.privilegeID,
				quoteSQLStringLiteral(row.privilegeName),
				quoteSQLStringLiteral(row.privilegeLevel),
				row.operationUserID,
				quoteSQLStringLiteral(row.grantedTime),
				row.withGrantOption,
			))
		}
		if err := bh.Exec(ctx, insertPrefix+strings.Join(values, ",")); err != nil {
			return err
		}
	}
	return nil
}

func loadCatalogRestoreIdentityMap(restoreCtx *systemCatalogRestoreContext) (*catalogRestoreIdentityMap, error) {
	sourceCtx := defines.AttachAccountId(restoreCtx.ctx, restoreCtx.sourceAccount)
	targetCtx := defines.AttachAccountId(restoreCtx.ctx, restoreCtx.targetAccount)

	sourceDatabaseSQL := fmt.Sprintf(
		"select cast(dat_id as char), datname from mo_catalog.mo_database {MO_TS = %d} "+
			"where account_id = %d order by dat_id",
		restoreCtx.snapshotTS, restoreCtx.sourceAccount,
	)
	sourceDatabases, err := getStringColsListFromTS(
		sourceCtx, restoreCtx.bh, sourceDatabaseSQL, restoreCtx.sourceAccount, restoreCtx.targetAccount, 0, 1,
	)
	if err != nil {
		return nil, err
	}
	targetDatabases, err := getStringColsList(
		targetCtx, restoreCtx.bh,
		fmt.Sprintf(
			"select cast(dat_id as char), datname from mo_catalog.mo_database where account_id = %d order by dat_id",
			restoreCtx.targetAccount,
		), 0, 1,
	)
	if err != nil {
		return nil, err
	}

	sourceObjectSQL := fmt.Sprintf(
		"select cast(coalesce(rel_logical_id, rel_id) as char), reldatabase, relname, relkind "+
			"from mo_catalog.mo_tables {MO_TS = %d} where account_id = %d order by rel_id",
		restoreCtx.snapshotTS, restoreCtx.sourceAccount,
	)
	sourceObjects, err := getStringColsListFromTS(
		sourceCtx, restoreCtx.bh, sourceObjectSQL, restoreCtx.sourceAccount, restoreCtx.targetAccount, 0, 1, 2, 3,
	)
	if err != nil {
		return nil, err
	}
	targetObjects, err := getStringColsList(
		targetCtx, restoreCtx.bh,
		fmt.Sprintf(
			"select cast(coalesce(rel_logical_id, rel_id) as char), reldatabase, relname, relkind "+
				"from mo_catalog.mo_tables where account_id = %d order by rel_id",
			restoreCtx.targetAccount,
		), 0, 1, 2, 3,
	)
	if err != nil {
		return nil, err
	}

	return buildCatalogRestoreIdentityMap(sourceDatabases, targetDatabases, sourceObjects, targetObjects)
}

func loadCatalogRestorePrincipalIdentityMap(
	restoreCtx *systemCatalogRestoreContext,
) (*catalogRestorePrincipalIdentityMap, error) {
	sourceCtx := defines.AttachAccountId(restoreCtx.ctx, restoreCtx.sourceAccount)
	targetCtx := defines.AttachAccountId(restoreCtx.ctx, restoreCtx.targetAccount)

	sourceUsers, err := getStringColsListFromTS(
		sourceCtx,
		restoreCtx.bh,
		fmt.Sprintf(
			"select cast(user_id as char), user_name from mo_catalog.mo_user {MO_TS = %d} order by user_id",
			restoreCtx.snapshotTS,
		),
		restoreCtx.sourceAccount,
		restoreCtx.targetAccount,
		0,
		1,
	)
	if err != nil {
		return nil, err
	}
	targetUsers, err := getStringColsList(
		targetCtx,
		restoreCtx.bh,
		"select cast(user_id as char), user_name from mo_catalog.mo_user order by user_id",
		0,
		1,
	)
	if err != nil {
		return nil, err
	}

	sourceRoles, err := getStringColsListFromTS(
		sourceCtx,
		restoreCtx.bh,
		fmt.Sprintf(
			"select cast(role_id as char), role_name from mo_catalog.mo_role {MO_TS = %d} order by role_id",
			restoreCtx.snapshotTS,
		),
		restoreCtx.sourceAccount,
		restoreCtx.targetAccount,
		0,
		1,
	)
	if err != nil {
		return nil, err
	}
	targetRoles, err := getStringColsList(
		targetCtx,
		restoreCtx.bh,
		"select cast(role_id as char), role_name from mo_catalog.mo_role order by role_id",
		0,
		1,
	)
	if err != nil {
		return nil, err
	}

	userIDs, err := buildCatalogRestoreNamedIdentityMap(sourceUsers, targetUsers)
	if err != nil {
		return nil, err
	}
	roleIDs, err := buildCatalogRestoreNamedIdentityMap(sourceRoles, targetRoles)
	if err != nil {
		return nil, err
	}
	return &catalogRestorePrincipalIdentityMap{userIDs: userIDs, roleIDs: roleIDs}, nil
}

func buildCatalogRestoreNamedIdentityMap(sourceRows, targetRows [][]string) (map[uint32]uint32, error) {
	targetIDs := make(map[string]uint32, len(targetRows))
	for _, row := range targetRows {
		id, err := parseCatalogUint32ID(row)
		if err != nil {
			return nil, err
		}
		targetIDs[row[1]] = id
	}

	identityMap := make(map[uint32]uint32, len(sourceRows))
	for _, row := range sourceRows {
		sourceID, err := parseCatalogUint32ID(row)
		if err != nil {
			return nil, err
		}
		if targetID, ok := targetIDs[row[1]]; ok {
			identityMap[sourceID] = targetID
		}
	}
	return identityMap, nil
}

func parseCatalogUint32ID(row []string) (uint32, error) {
	id, err := parseCatalogID(row, 2)
	if err != nil {
		return 0, err
	}
	if id > uint64(^uint32(0)) {
		return 0, moerr.NewInternalErrorNoCtx("catalog identity exceeds uint32")
	}
	return uint32(id), nil
}

func resolvePublicationRestoreIdentity(
	ctx context.Context,
	pubInfo *pubsub.PubInfo,
	targetAccounts map[string]*pubsub.AccountInfo,
	principalMap *catalogRestorePrincipalIdentityMap,
) (publicationRestoreIdentity, error) {
	targetAccount, ok := targetAccounts[pubInfo.PubAccountName]
	if !ok || targetAccount == nil || targetAccount.Id < 0 {
		return publicationRestoreIdentity{}, moerr.NewInternalErrorf(
			ctx,
			"cannot restore publication %s: target account %s does not exist",
			pubInfo.PubName,
			pubInfo.PubAccountName,
		)
	}
	targetUserID, ok := principalMap.userIDs[pubInfo.Creator]
	if !ok {
		return publicationRestoreIdentity{}, moerr.NewInternalErrorf(
			ctx,
			"cannot restore publication %s: creator user %d does not exist in target account %s",
			pubInfo.PubName,
			pubInfo.Creator,
			pubInfo.PubAccountName,
		)
	}
	targetRoleID, ok := principalMap.roleIDs[pubInfo.Owner]
	if !ok {
		return publicationRestoreIdentity{}, moerr.NewInternalErrorf(
			ctx,
			"cannot restore publication %s: owner role %d does not exist in target account %s",
			pubInfo.PubName,
			pubInfo.Owner,
			pubInfo.PubAccountName,
		)
	}
	return publicationRestoreIdentity{
		accountID: uint32(targetAccount.Id),
		userID:    targetUserID,
		roleID:    targetRoleID,
	}, nil
}

func buildCatalogRestoreIdentityMap(
	sourceDatabases [][]string,
	targetDatabases [][]string,
	sourceObjects [][]string,
	targetObjects [][]string,
) (*catalogRestoreIdentityMap, error) {
	targetDatabaseIDs := make(map[string]uint64, len(targetDatabases))
	for _, row := range targetDatabases {
		id, err := parseCatalogID(row, 2)
		if err != nil {
			return nil, err
		}
		targetDatabaseIDs[row[1]] = id
	}
	databaseIDs := make(map[uint64]uint64, len(sourceDatabases))
	for _, row := range sourceDatabases {
		sourceID, err := parseCatalogID(row, 2)
		if err != nil {
			return nil, err
		}
		if targetID, ok := targetDatabaseIDs[row[1]]; ok {
			databaseIDs[sourceID] = targetID
		}
	}

	targetObjectIDs := make(map[catalogObjectName]uint64, len(targetObjects))
	for _, row := range targetObjects {
		identity, err := parseCatalogObjectIdentity(row)
		if err != nil {
			return nil, err
		}
		targetObjectIDs[identity.catalogObjectName] = identity.id
	}
	objectIDs := make(map[uint64]uint64, len(sourceObjects))
	for _, row := range sourceObjects {
		identity, err := parseCatalogObjectIdentity(row)
		if err != nil {
			return nil, err
		}
		if targetID, ok := targetObjectIDs[identity.catalogObjectName]; ok {
			objectIDs[identity.id] = targetID
		}
	}

	return &catalogRestoreIdentityMap{databaseIDs: databaseIDs, objectIDs: objectIDs}, nil
}

func parseCatalogID(row []string, expectedColumns int) (uint64, error) {
	if len(row) != expectedColumns {
		return 0, moerr.NewInternalErrorNoCtx("invalid catalog identity row")
	}
	id, err := strconv.ParseUint(row[0], 10, 64)
	if err != nil {
		return 0, err
	}
	return id, nil
}

func parseCatalogObjectIdentity(row []string) (catalogObjectIdentity, error) {
	id, err := parseCatalogID(row, 4)
	if err != nil {
		return catalogObjectIdentity{}, err
	}
	objectType := objectTypeTable.String()
	if row[3] == catalog.SystemViewRel {
		objectType = objectTypeView.String()
	}
	return catalogObjectIdentity{
		id: id,
		catalogObjectName: catalogObjectName{
			database:   row[1],
			name:       row[2],
			objectType: objectType,
		},
	}, nil
}

const rolePrivilegeRestoreSelectSQL = "select cast(role_id as char), role_name, obj_type, cast(obj_id as char), " +
	"cast(privilege_id as char), privilege_name, privilege_level, " +
	"cast(coalesce(operation_user_id, 0) as char), cast(granted_time as char), " +
	"cast(with_grant_option as char) from mo_catalog.mo_role_privs"

func loadRolePrivilegesAtSnapshot(restoreCtx *systemCatalogRestoreContext) ([]rolePrivilegeRestoreRow, error) {
	sourceCtx := defines.AttachAccountId(restoreCtx.ctx, restoreCtx.sourceAccount)
	sql := fmt.Sprintf(
		rolePrivilegeRestoreSelectSQL+" {MO_TS = %d} "+
			"order by role_id, obj_type, obj_id, privilege_id, privilege_level",
		restoreCtx.snapshotTS,
	)
	cols, err := getStringColsListFromTS(
		sourceCtx, restoreCtx.bh, sql, restoreCtx.sourceAccount, restoreCtx.targetAccount,
		0, 1, 2, 3, 4, 5, 6, 7, 8, 9,
	)
	if err != nil {
		return nil, err
	}

	return parseRolePrivilegeRestoreRows(restoreCtx.ctx, cols)
}

func parseRolePrivilegeRestoreRows(ctx context.Context, cols [][]string) ([]rolePrivilegeRestoreRow, error) {
	rows := make([]rolePrivilegeRestoreRow, 0, len(cols))
	for _, col := range cols {
		if len(col) != 10 {
			return nil, moerr.NewInternalError(ctx, "invalid mo_role_privs restore row")
		}
		roleID, err := strconv.ParseInt(col[0], 10, 64)
		if err != nil {
			return nil, err
		}
		objectID, err := strconv.ParseUint(col[3], 10, 64)
		if err != nil {
			return nil, err
		}
		privilegeID, err := strconv.ParseInt(col[4], 10, 64)
		if err != nil {
			return nil, err
		}
		operationUserID, err := strconv.ParseUint(col[7], 10, 64)
		if err != nil {
			return nil, err
		}
		withGrantOption, err := strconv.ParseBool(col[9])
		if err != nil {
			if col[9] == "0" || col[9] == "1" {
				withGrantOption = col[9] == "1"
			} else {
				return nil, err
			}
		}
		rows = append(rows, rolePrivilegeRestoreRow{
			roleID:          roleID,
			roleName:        col[1],
			objectType:      col[2],
			objectID:        objectID,
			privilegeID:     privilegeID,
			privilegeName:   col[5],
			privilegeLevel:  col[6],
			operationUserID: operationUserID,
			grantedTime:     col[8],
			withGrantOption: withGrantOption,
		})
	}
	return rows, nil
}

func remapRolePrivilegeObjectID(
	row rolePrivilegeRestoreRow,
	identityMap *catalogRestoreIdentityMap,
) (newObjectID uint64, found bool, err error) {
	// Wildcard account/database/table privileges deliberately use object ID 0.
	// Zero is a sentinel, not an identity, and therefore must never be remapped.
	if row.objectID == objectIDAll {
		return row.objectID, true, nil
	}

	switch row.objectType {
	case objectTypeDatabase.String():
		if row.privilegeLevel != privilegeLevelDatabase.String() {
			return 0, false, moerr.NewInternalErrorNoCtx("nonzero database privilege has an invalid level")
		}
		newObjectID, found = identityMap.databaseIDs[row.objectID]
		return newObjectID, found, nil
	case objectTypeTable.String(), objectTypeView.String():
		switch row.privilegeLevel {
		case privilegeLevelStar.String(), privilegeLevelDatabaseStar.String():
			newObjectID, found = identityMap.databaseIDs[row.objectID]
			return newObjectID, found, nil
		case privilegeLevelDatabaseTable.String(), privilegeLevelTable.String():
			newObjectID, found = identityMap.objectIDs[row.objectID]
			return newObjectID, found, nil
		default:
			return 0, false, moerr.NewInternalErrorNoCtx("nonzero table or view privilege has an invalid level")
		}
	case objectTypeFunction.String():
		// UDF metadata is copied verbatim from mo_user_defined_function, whose
		// function_id is tenant-local. Unlike databases and relations, no DDL
		// recreation allocates a new target identity for this catalog row.
		return row.objectID, true, nil
	default:
		return 0, false, moerr.NewInternalErrorNoCtxf(
			"cannot restore nonzero object ID for privilege object type %s", row.objectType,
		)
	}
}

// restoreDatabaseRoutineCatalogs restores the functions and stored procedures
// of one database, as they were at snapshotTS, after its tables and before its
// views: a view's definition is bound when it is re-created, so the functions
// it calls must exist by then. The rows are copied, not re-created, so ids,
// owners and revision history are those of the snapshot, as in an account
// restore. Rows the database has now are removed first: dropping a database
// from the restore's background executor does not remove them.
func restoreDatabaseRoutineCatalogs(
	ctx context.Context,
	sid string,
	bh BackgroundExec,
	dbName string,
	snapshotTS int64,
	account uint32,
) error {
	accountCtx := defines.AttachAccountId(ctx, account)
	sourceSnapshot := fmt.Sprintf(" {MO_TS = %d}", snapshotTS)
	dbFilter := "db = " + quoteSQLStringLiteral(dbName)
	scope := "function_id in (select function_id from mo_catalog.mo_user_defined_function where " + dbFilter + ")"

	revisionsReady, err := functionRevisionCatalogAvailable(accountCtx, bh)
	if err != nil {
		return err
	}
	if revisionsReady {
		if err = bh.Exec(accountCtx, "delete from mo_catalog.mo_function_revisions where "+scope); err != nil {
			return err
		}
	}
	for _, stmt := range []string{
		"delete from mo_catalog.mo_user_defined_function where " + dbFilter,
		"delete from mo_catalog.mo_stored_procedure where " + dbFilter,
	} {
		if err = bh.Exec(accountCtx, stmt); err != nil {
			return err
		}
	}

	copied := false
	for _, catalogName := range []string{"mo_user_defined_function", "mo_stored_procedure"} {
		schema, err := historicalCatalogColumns(accountCtx, bh, catalogName, sourceSnapshot, account)
		if err != nil {
			return err
		}
		if schema == "" {
			continue
		}
		if err = validateDatabaseRoutinePrincipals(accountCtx, bh, snapshotTS, account, dbName, sourceSnapshot, catalogName); err != nil {
			return err
		}
		mode, err := historicalRoutineSQLModeExpression(accountCtx, bh, catalogName, sourceSnapshot, account)
		if err != nil {
			return err
		}
		_, targetColumns, sourceColumns, err := routineCatalogCopyColumns(catalogName, schema, mode)
		if err != nil {
			return err
		}
		table := qualifiedTableName(moCatalog, catalogName)
		if err = bh.Exec(accountCtx, fmt.Sprintf("insert into %s (%s) select %s from %s%s where %s",
			table, targetColumns, sourceColumns, table, sourceSnapshot, dbFilter)); err != nil {
			return err
		}
		copied = copied || catalogName == "mo_user_defined_function"
	}
	if !copied {
		return nil
	}

	// Copy the revisions of the restored functions when the snapshot's
	// revision table has the current contract, as an account restore does.
	revisionSchema, err := historicalCatalogColumns(accountCtx, bh, "mo_function_revisions", sourceSnapshot, account)
	if err != nil {
		return err
	}
	historicalRevisions := revisionSchema != ""
	for _, column := range strings.Split(functionRevisionCatalogColumns, ", ") {
		historicalRevisions = historicalRevisions && strings.Contains(revisionSchema, " "+column+" ")
	}
	if historicalRevisions {
		if !revisionsReady {
			return moerr.NewNotSupportedNoCtxf("restoring the functions of database %s before the function revision catalog upgrade", dbName)
		}
		if err = bh.Exec(accountCtx, fmt.Sprintf(
			"insert into mo_catalog.mo_function_revisions (%s) select %s from mo_catalog.mo_function_revisions%s "+
				"where function_id in (select function_id from mo_catalog.mo_user_defined_function%s where %s)",
			functionRevisionCatalogColumns, functionRevisionCatalogColumns, sourceSnapshot, sourceSnapshot, dbFilter)); err != nil {
			return err
		}
	}
	if revisionsReady {
		if err = validateRestoredFunctionRevisions(ctx, bh, accountCtx, scope); err != nil {
			return err
		}
		if err = validateRestoredFunctionHeads(ctx, bh, accountCtx, scope); err != nil {
			return err
		}
		if err = publishRestoredPythonArtifactsIn(ctx, sid, bh, accountCtx, account, scope); err != nil {
			return err
		}
	}
	if _, db, enabled := fault.TriggerFaultWithContext(accountCtx, "restore-after-database-routines"); enabled && db == dbName {
		return moerr.NewInternalError(ctx, "injected failure after database routine restore")
	}
	return nil
}

// historicalCatalogColumns lists a mo_catalog table's columns at a snapshot,
// lower case and space separated with a space at each end, or "" when the
// table did not exist then.
func historicalCatalogColumns(ctx context.Context, bh BackgroundExec, table, sourceSnapshot string, account uint32) (string, error) {
	rows, err := getStringColsList(ctx, bh, fmt.Sprintf(
		"select attname from mo_catalog.mo_columns%s where account_id = %d and att_database = 'mo_catalog' and att_relname = %s",
		sourceSnapshot, account, quoteSQLStringLiteral(table)), 0)
	if err != nil || len(rows) == 0 {
		return "", err
	}
	var b strings.Builder
	b.WriteByte(' ')
	for _, row := range rows {
		b.WriteString(strings.ToLower(row[0]))
		b.WriteByte(' ')
	}
	return b.String(), nil
}
