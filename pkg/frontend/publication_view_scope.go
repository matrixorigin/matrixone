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
	"errors"
	"fmt"
	"math"
	"slices"
	"strings"
	"sync"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/pubsub"
	"github.com/matrixorigin/matrixone/pkg/common/sqlquote"
	"github.com/matrixorigin/matrixone/pkg/defines"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	"github.com/matrixorigin/matrixone/pkg/sql/plan"
	"github.com/matrixorigin/matrixone/pkg/util/json"
	"github.com/matrixorigin/matrixone/pkg/util/metric/mometric"
	"github.com/matrixorigin/matrixone/pkg/util/sysview"
	"github.com/matrixorigin/matrixone/pkg/util/trace/impl/motrace"
)

// getPublicationRelationsFormat reads the relations of one publication source
// database inside the caller's transaction. Views are included: they are valid
// members of an explicit table list even though SHOW TABLES hides them inside
// subscription databases. rel_id separates row-replacing schema changes
// (ALTER TABLE column add/drop and ALTER VIEW allocate a new rel_id) and
// rel_version separates in-place ones (ALTER TABLE RENAME COLUMN preserves
// the rel_id and bumps rel_version), so the stability comparison sees every
// schema change that alters what a view binds.
const getPublicationRelationsFormat = `select relname, relkind, coalesce(viewdef, ''), rel_id, rel_version from mo_catalog.mo_tables where reldatabase = '%s' and account_id = %d`

// getPublicationSystemRelationFormat reads every catalog row of one relation of
// a system database under the system account, so account ownership and the
// cluster relation kind are visible.
const getPublicationSystemRelationFormat = `select relkind, account_id from mo_catalog.mo_tables where reldatabase = '%s' and relname = '%s'`

type publicationRelation struct {
	relID      uint64
	relVersion uint64
	relKind    string
	viewDef    string
}

// publicationRelationRef is one relation a published view needs. database is
// the physical database the relation was bound to; it is empty only for
// references that the publication database itself owns.
type publicationRelationRef struct {
	database string
	relation string
	// foreign marks bindings that a table list can never represent: another
	// account, a nested subscription, or a snapshot time travel.
	foreign bool
	// qualified marks references written with an explicit database prefix.
	// Same-database qualified references cannot be admitted by DDL or use
	// the private-dependency allowance at runtime.
	qualified bool
}

// publicationSessionLowerCaseTableNames reads the validating session's
// lower_case_table_names mode and refuses any context that cannot name one:
// a scope validation parses view definitions stored before the binder
// persisted their creation-time mode, and certifying their relations under a
// guessed mode would admit a scope the subscribers cannot bind - or reject a
// complete one - because the same instance-global mode is what the DDL
// session and every subscriber session resolve identifier case with. The
// variable is registered int-typed global and dynamic; a session unable to
// produce its int value fails the DDL explicitly instead of being answered
// with a fabricated mode.
func publicationSessionLowerCaseTableNames(ctx context.Context, ses FeSession) (int64, error) {
	value, err := ses.GetSessionSysVar("lower_case_table_names")
	if err != nil {
		return 0, err
	}
	mode, ok := value.(int64)
	if !ok {
		return 0, moerr.NewInternalError(ctx,
			"cannot validate publication view scope: session variable lower_case_table_names is unavailable")
	}
	return mode, nil
}

// publicationBackgroundLowerCaseTableNames resolves the case mode of a
// scope validation that runs without a user session in scope - the snapshot
// and PITR replays that re-create publications inside a background
// executor. The trustworthy context there is the replay executor's own
// session: it is the parse context the same executor replays the restored
// view definitions with, so certifying a publication's scope under exactly
// that mode keeps the validation on the resolution the replay itself uses.
func publicationBackgroundLowerCaseTableNames(ctx context.Context, bh BackgroundExec) (int64, error) {
	executor, ok := bh.(*backExec)
	if !ok || executor == nil || executor.backSes == nil {
		return 0, moerr.NewInternalError(ctx,
			"cannot validate publication view scope: session variable lower_case_table_names is unavailable")
	}
	return publicationSessionLowerCaseTableNames(ctx, executor.backSes)
}

// validatePublicationTableScope checks the explicit publication members and
// the dependency closure of their Views. Same-database dependencies can stay
// private, but missing or unsupported sources must not make CREATE PUBLICATION
// or CREATE DATABASE ... FROM accept a definition that cannot bind.
// tableNames are the deduplicated requested members; ctx is bound to the
// source account of dbName and bh is inside the publication transaction.
// Neither the walk nor the binding probes add members to the publication.
// targetAccountIDs are the accounts that may subscribe to the publication.
//
// The name walk only proves the dependency names exist: after
// the closure walk every selected view is also bound through its stored
// definition - the same persisted-view binding a subscriber repeats on every
// query - inside the caller's transaction as pure metadata binding, so a view
// whose required columns were removed (a base table dropped and recreated
// with an incompatible schema) is rejected before any catalog write, no
// expression of the definition is ever evaluated, no function of it is ever
// executed, session temporary tables stay out of resolution, and the call
// the binder sends to user-defined functions is refused with the stable
// subscription-resolution error.
//
// The relation snapshot, the closure walk and each binding probe are separate
// statements, and RC advances the catalog snapshot per statement while ALTER
// VIEW and ALTER TABLE need only the shared database lock this transaction
// already holds. A view redefined between those statements could pass
// the name walk through its old definition and the probe through its new one,
// and schema changes are split across the catalog's own identity fields:
// row-replacing alters allocate a new rel_id while leaving kind and definition
// text untouched, and an in-place ALTER TABLE RENAME COLUMN preserves the
// rel_id and bumps rel_version instead. After the probe the relations are
// re-read and compared by their complete identity - rel_id, rel_version,
// relkind and the stored definition - so any definition or schema change
// revalidates the whole scope against the newer catalog, and a relation that
// keeps changing fails closed instead of admitting an unvalidated scope.
func validatePublicationTableScope(
	ctx context.Context,
	bh BackgroundExec,
	dbName string,
	tableNames []string,
	targetAccountIDs []uint32,
	sessionLowerCaseTableNames int64,
) error {
	if len(tableNames) == 0 {
		return nil
	}
	sourceAccountID, err := defines.GetAccountId(ctx)
	if err != nil {
		return err
	}
	for attempt := 1; ; attempt++ {
		relations, err := getPublicationDatabaseRelations(ctx, bh, dbName)
		if err != nil {
			return err
		}
		boundViews, checked, err := publicationScopeWalkViews(
			ctx, bh, dbName, tableNames, targetAccountIDs, sourceAccountID, relations,
			sessionLowerCaseTableNames)
		if err != nil {
			return err
		}
		if len(boundViews) > 0 {
			// Dependency names are independent of the public table list. Prove
			// that all stored definitions still bind the current catalog.
			if err := validatePublicationViewBindings(ctx, bh, dbName, boundViews); err != nil {
				return err
			}
		}
		latest, err := getPublicationDatabaseRelations(ctx, bh, dbName)
		if err != nil {
			return err
		}
		changed := ""
		for _, name := range checked {
			if latest[name] != relations[name] {
				changed = name
				break
			}
		}
		if changed == "" {
			return nil
		}
		if attempt >= publicationScopeMaxValidationAttempts {
			return moerr.NewInternalErrorf(ctx,
				"table-level publication for database '%s' cannot publish relation '%s': its definition changed during validation, retry the statement",
				dbName, changed)
		}
	}
}

// publicationScopeMaxValidationAttempts bounds the revalidation loop of
// validatePublicationTableScope against a definition that keeps changing.
const publicationScopeMaxValidationAttempts = 3

// publicationScopeWalkViews proves every requested view's dependency closure
// stays in the permitted catalog domain. It returns the views to bind and
// the relations whose identities must stay stable across those probes.
// sessionLowerCaseTableNames is the validating session's own case mode; it
// is the resolution context for definitions stored before relations recorded
// their creation-time mode, the same mode the DDL session and every
// subscriber session resolve identifier case with.
func publicationScopeWalkViews(
	ctx context.Context,
	bh BackgroundExec,
	dbName string,
	tableNames []string,
	targetAccountIDs []uint32,
	sourceAccountID uint32,
	relations map[string]publicationRelation,
	sessionLowerCaseTableNames int64,
) ([]string, []string, error) {
	checked := append([]string(nil), tableNames...)
	explicit := make(map[string]struct{}, len(tableNames))
	seenPrivate := make(map[string]struct{})
	pendingViews := make([]string, 0, len(tableNames))
	for _, name := range tableNames {
		relation, ok := relations[name]
		// Source SHOW TABLES includes sequences, but subscriptions cannot
		// expose them. Check the catalog kind for both new and inherited lists.
		if !ok || relation.relKind == catalog.SystemSequenceRel {
			return nil, nil, moerr.NewInternalErrorf(ctx, "table '%s' not exists", name)
		}
		explicit[name] = struct{}{}
		if relation.relKind == catalog.SystemViewRel {
			pendingViews = append(pendingViews, name)
		}
	}

	visitedViews := make(map[string]struct{}, len(pendingViews))
	boundViews := make([]string, 0, len(pendingViews))
	for len(pendingViews) > 0 {
		viewName := pendingViews[0]
		pendingViews = pendingViews[1:]
		if _, done := visitedViews[viewName]; done {
			continue
		}
		visitedViews[viewName] = struct{}{}
		boundViews = append(boundViews, viewName)

		refs, err := publicationViewRelationRefs(ctx, relations[viewName].viewDef, dbName, sourceAccountID, viewName, sessionLowerCaseTableNames, nil)
		if err != nil {
			return nil, nil, err
		}
		for _, ref := range refs {
			if ref.foreign {
				return nil, nil, moerr.NewInternalErrorf(ctx,
					"table-level publication for database '%s' cannot publish view '%s': it depends on relation '%s.%s' bound to another account, subscription, or snapshot",
					dbName, viewName, ref.database, ref.relation)
			}
			if isPublicationSystemDatabase(ref.database) {
				// The subscriber resolves qualified system references inside
				// its own account, so they are published only when the
				// subscriber accounts can actually resolve them.
				available, err := publicationSystemRelationAvailable(ctx, bh, ref.database, ref.relation, targetAccountIDs)
				if err != nil {
					return nil, nil, err
				}
				if !available {
					return nil, nil, moerr.NewInternalErrorf(ctx,
						"table-level publication for database '%s' cannot publish view '%s': system relation '%s.%s' is not available to its subscriber accounts",
						dbName, viewName, ref.database, ref.relation)
				}
				continue
			}
			if ref.database != dbName {
				return nil, nil, moerr.NewInternalErrorf(ctx,
					"table-level publication for database '%s' cannot publish view '%s': it depends on relation '%s.%s' outside the publication database",
					dbName, viewName, ref.database, ref.relation)
			}
			relation, exists := relations[ref.relation]
			if !exists {
				return nil, nil, moerr.NewInternalErrorf(ctx,
					"view '%s' depends on table '%s' which does not exist in database '%s'",
					viewName, ref.relation, dbName)
			}
			if _, listed := explicit[ref.relation]; listed {
				continue // All explicit Views were enqueued at entry.
			}
			if _, seen := seenPrivate[ref.relation]; seen {
				continue
			}
			if !publicationAllowsPrivateRelation(relation.relKind) {
				return nil, nil, moerr.NewNotSupportedf(ctx,
					"published view '%s' cannot use private relation '%s.%s' of kind '%s'",
					viewName, dbName, ref.relation, relation.relKind)
			}
			seenPrivate[ref.relation] = struct{}{}
			checked = append(checked, ref.relation)
			if relation.relKind == catalog.SystemViewRel {
				pendingViews = append(pendingViews, ref.relation)
			}
		}
	}
	return boundViews, checked, nil
}

// validatePublicationViewBindings binds one published view through its stored
// definition inside the caller's transaction, as pure metadata binding: the
// defines.PublicationViewBinding marker on the probe statement makes the
// wrapper-supplied statement keep identifier source case, keeps the build at
// the metadata boundary in front of the optimizer's rewrite pipeline, and
// gates the binder's eager-evaluation sites (the fold switch, LIMIT/OFFSET
// folding and window frame-bound evaluation: no expression of the definition
// is evaluated, no function of it is executed, and no pipeline is built or
// run), resolves persisted objects only (session temporary tables stay out
// of name resolution), and refuses user-defined function binding with a
// distinguishable error. The binding
// runs with the publication database as its current database - the
// creation-time context of the definition - so function calls are adjudicated
// by the same real binder precedence the view was created under. Binding
// alone is the probe's complete answer - the same persisted-view binding a
// subscriber's first query performs - so a view whose base table was dropped
// and recreated with an incompatible schema (its column missing) fails here
// instead of creating a subscription that fails on every query, and a view
// whose call the binder sends to user-defined functions fails here with the
// stable subscription-resolution error. Probe failures are classified before
// they reach that message: semantic bind failures keep the stable broken-view
// verdict, while cancellation, query interruption and the transaction
// retry/conflict family propagate unchanged, with their original identity
// and code, so the DDL layer can retry on them and report real interruptions
// instead of a misleading broken-view error.
func validatePublicationViewBindings(
	ctx context.Context,
	bh BackgroundExec,
	dbName string,
	viewNames []string,
) error {
	for _, viewName := range viewNames {
		bh.ClearExecResultSet()
		if err := bh.Exec(
			defines.WithPublicationViewBinding(ctx),
			publicationViewBindingSQL(dbName, viewName)); err != nil {
			var udf *plan.UdfDisallowedInPublicationViewBinding
			if errors.As(err, &udf) {
				return moerr.NewInternalErrorf(ctx,
					"table-level publication for database '%s' cannot publish view '%s': it calls user-defined function '%s', and user-defined functions do not resolve through subscriptions",
					dbName, viewName, udf.Name)
			}
			if isPublicationProbeInfrastructureError(err) {
				// Cancellation, query interruption and the transaction
				// retry/conflict family must keep their original identity and
				// code: the DDL layer retries on them and reports the real
				// interruptions to the session, while the wrap below would
				// turn an interrupted or conflicted validation into a
				// misleading broken-view error and close its retry path.
				return err
			}
			return moerr.NewInternalErrorf(ctx,
				"table-level publication for database '%s' cannot publish view '%s': its stored definition no longer binds the published relations: %s",
				dbName, viewName, err.Error())
		}
		bh.ClearExecResultSet()
	}
	return nil
}

// isPublicationProbeInfrastructureError classifies a binding-probe failure
// as an execution- or transaction-layer condition the probe's caller must
// handle with the error's own identity: context cancellation and deadlines,
// query interruption, the transaction retry and write-conflict family, and
// every code moerr.MustRollbackTxn treats as fatal to the owning transaction
// (deadlocks, backend loss). The lock-wait-timeout family is matched
// separately because the shared policy deliberately keeps it statement-scoped:
// the timeout is still an infrastructure condition, not a property of the
// stored definition, so the probe forwards its identity instead of verdicting
// a broken view. Everything else from the probe is a semantic property of the
// stored definition - a missing relation, a missing column, a resolution
// failure - and keeps receiving the stable broken-view verdict below; only
// forwarding infrastructure conditions with their own code keeps that message
// truthful.
func isPublicationProbeInfrastructureError(err error) bool {
	if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return true
	}
	// The probe fails inside the whole executor depth, so the code is matched
	// through wrapped chains, not only on the error the surface returns;
	// moerr.MustRollbackTxn already unwraps on its own.
	var moErr *moerr.Error
	if errors.As(err, &moErr) {
		switch moErr.ErrorCode() {
		case moerr.ErrQueryInterrupted, moerr.ErrTxnNeedRetry,
			moerr.ErrTxnNeedRetryWithDefChanged, moerr.ErrTAENeedRetry,
			moerr.ErrTxnWriteConflict:
			return true
		}
	}
	// The lock-wait-timeout family is statement-scoped in the shared rollback
	// policy, so MustRollbackTxn no longer surfaces it, and errors.As only
	// yields the first error of matched type: match the two codes through
	// every wrapped and joined cause to keep the probe's identity behavior
	// for this family unchanged.
	if isLockWaitTimeoutIdentity(err) {
		return true
	}
	return moerr.MustRollbackTxn(err)
}

// isLockWaitTimeoutIdentity reports whether err carries a local or owner-side
// lock-wait-timeout code anywhere in its wrapped or joined error tree. Every
// element of a joined chain is checked, so a timeout joined behind another
// error keeps its infrastructure identity.
func isLockWaitTimeoutIdentity(err error) bool {
	if e, ok := err.(*moerr.Error); ok && e != nil {
		switch e.ErrorCode() {
		case moerr.ErrLockWaitTimeout, moerr.ErrRemoteLockWaitTimeout:
			return true
		}
	}
	switch e := err.(type) {
	case interface{ Unwrap() []error }:
		for _, cause := range e.Unwrap() {
			if isLockWaitTimeoutIdentity(cause) {
				return true
			}
		}
	case interface{ Unwrap() error }:
		return isLockWaitTimeoutIdentity(e.Unwrap())
	}
	return false
}

// publicationViewBindingSQL is the empty-result statement whose executed form
// is the metadata binding of one published view: under the
// defines.PublicationViewBinding marker the background executor never builds
// or runs a pipeline for it, it only binds the stored definition.
func publicationViewBindingSQL(dbName, viewName string) string {
	return "select * from " + sqlquote.QualifiedIdent(dbName, viewName) + " limit 0"
}

func getPublicationDatabaseRelations(
	ctx context.Context,
	bh BackgroundExec,
	dbName string,
) (map[string]publicationRelation, error) {
	accountId, err := defines.GetAccountId(ctx)
	if err != nil {
		return nil, err
	}
	sql := fmt.Sprintf(getPublicationRelationsFormat, sanitizeSQLInput(dbName), accountId)

	bh.ClearExecResultSet()
	if err = bh.Exec(ctx, sql); err != nil {
		return nil, err
	}

	erArray, err := getResultSet(ctx, bh)
	if err != nil {
		return nil, err
	}

	relations := make(map[string]publicationRelation)
	for _, result := range erArray {
		for i := uint64(0); i < result.GetRowCount(); i++ {
			name, err := result.GetString(ctx, i, 0)
			if err != nil {
				return nil, err
			}
			relKind, err := result.GetString(ctx, i, 1)
			if err != nil {
				return nil, err
			}
			viewDef, err := result.GetString(ctx, i, 2)
			if err != nil {
				return nil, err
			}
			relID, err := result.GetUint64(ctx, i, 3)
			if err != nil {
				return nil, err
			}
			relVersion, err := result.GetUint64(ctx, i, 4)
			if err != nil {
				return nil, err
			}
			relations[name] = publicationRelation{relID: relID, relVersion: relVersion, relKind: relKind, viewDef: viewDef}
		}
	}
	return relations, nil
}

// publicationSystemRelationAvailable reports whether a relation of a system
// database resolves inside the publication's subscriber accounts. A subscriber
// binds qualified system references in its own account: cluster relations
// resolve through the system account, the shared mo_catalog relation trio
// resolves for every account, and every other system relation resolves only
// for an account that owns its own catalog row - so every concrete target
// account must own a row of the relation. Relations like mo_catalog.mo_account
// and the whole mo_task database are created for the system account only, so
// publishing a view over them to a general account would reproduce the broken
// subscription this validator exists to reject.
func publicationSystemRelationAvailable(
	ctx context.Context,
	bh BackgroundExec,
	database string,
	relation string,
	targetAccountIDs []uint32,
) (bool, error) {
	if publicationSharedCatalogRelation(database, relation) {
		return true, nil
	}

	sql := fmt.Sprintf(
		getPublicationSystemRelationFormat,
		sanitizeSQLInput(database), sanitizeSQLInput(relation))
	systemCtx := defines.AttachAccountId(ctx, catalog.System_Account)
	bh.ClearExecResultSet()
	if err := bh.Exec(systemCtx, sql); err != nil {
		return false, err
	}

	erArray, err := getResultSet(systemCtx, bh)
	if err != nil {
		return false, err
	}

	hasGeneralRow := false
	ownedAccounts := make(map[uint64]struct{})
	for _, result := range erArray {
		for i := uint64(0); i < result.GetRowCount(); i++ {
			relKind, err := result.GetString(systemCtx, i, 0)
			if err != nil {
				return false, err
			}
			if relKind == catalog.SystemClusterRel {
				return true, nil
			}
			accountId, err := result.GetUint64(systemCtx, i, 1)
			if err != nil {
				return false, err
			}
			ownedAccounts[accountId] = struct{}{}
			if accountId != uint64(catalog.System_Account) {
				hasGeneralRow = true
			}
		}
	}
	for _, target := range targetAccountIDs {
		if target == publicationTargetAnyGeneralAccount {
			// ACCOUNT ALL includes accounts created after the publication:
			// judge the relation as a general subscriber resolves it. A row
			// owned by an existing general account shows an account that
			// already resolves it. A relation the account-initialization
			// contract provisions for every account CREATE ACCOUNT creates
			// resolves for future subscribers from the moment they exist, so
			// it stays publishable on a fresh system that has created no
			// general account yet; relations the system account keeps to
			// itself have no such evidence.
			return hasGeneralRow ||
				publicationSystemRelationProvisionedAtAccountCreation(database, relation), nil
		}
		if _, owned := ownedAccounts[uint64(target)]; !owned {
			// The relation resolves inside the target's own catalog only;
			// another account owning a row cannot substitute for it.
			return false, nil
		}
	}
	return true, nil
}

func publicationSharedCatalogRelation(database, relation string) bool {
	if strings.EqualFold(database, catalog.MO_CATALOG) {
		switch strings.ToLower(relation) {
		case catalog.MO_DATABASE, catalog.MO_TABLES, catalog.MO_COLUMNS:
			return true
		}
	}
	return false
}

// publicationSystemRelationAvailableToAccount is the binding-time check. It
// does not retrieve or accumulate catalog rows owned by unrelated tenants.
func publicationSystemRelationAvailableToAccount(ctx context.Context, bh BackgroundExec, database, relation string, account uint32) (bool, error) {
	sql := fmt.Sprintf(`select 1 from mo_catalog.mo_tables where reldatabase = '%s' and relname = '%s' and (account_id = %d or relkind = '%s') limit 1`,
		sanitizeSQLInput(database), sanitizeSQLInput(relation), account, catalog.SystemClusterRel)
	systemCtx := defines.AttachAccountId(ctx, catalog.System_Account)
	bh.ClearExecResultSet()
	if err := bh.Exec(systemCtx, sql); err != nil {
		return false, err
	}
	results, err := getResultSet(systemCtx, bh)
	return execResultArrayHasData(results), err
}

// publicationProvisionedSystemRelations is built once per process from the
// account-initialization sources themselves and holds the "database.relation"
// keys (lowercase) of the system relations CREATE ACCOUNT provisions for
// every account it creates.
var (
	publicationProvisionedSystemRelationsOnce sync.Once
	publicationProvisionedSystemRelationsSet  map[string]struct{}
)

// publicationSystemRelationProvisionedAtAccountCreation reports whether the
// account-initialization contract provisions a row of this relation for every
// account CREATE ACCOUNT creates: the general-tenant initialization executes
// every createSqls statement except the sys-only set, installs the
// account-visible trace and metric relations, and installs the information_
// schema and mysql views. An ACCOUNT ALL publication extends to accounts
// created after the publication, so availability of such relations follows
// the contract rather than the accounts that happen to exist when the
// publication is created; relations the system account keeps to itself are
// provisioned for accounts it never creates and stay unavailable.
func publicationSystemRelationProvisionedAtAccountCreation(
	database, relation string,
) bool {
	publicationProvisionedSystemRelationsOnce.Do(func() {
		publicationProvisionedSystemRelationsSet = buildPublicationProvisionedSystemRelations()
	})
	key := publicationProvisionedSymbolKey(database, relation)
	_, provisioned := publicationProvisionedSystemRelationsSet[key]
	return provisioned
}

func publicationProvisionedSymbolKey(database, relation string) string {
	return strings.ToLower(database) + "." + strings.ToLower(relation)
}

func buildPublicationProvisionedSystemRelations() map[string]struct{} {
	provisioned := make(map[string]struct{})
	collect := func(sql string) {
		statements, err := parsers.Parse(context.Background(), dialect.MYSQL, sql, 1)
		if err != nil {
			// The sets are assembled from the same literals the initializer
			// executes; an unparsable element stays unconsumed instead of
			// broadening availability.
			return
		}
		defer freeStatements(statements)
		record := func(name *tree.TableName) {
			if name == nil || name.SchemaName == "" {
				return
			}
			provisioned[publicationProvisionedSymbolKey(string(name.SchemaName), string(name.ObjectName))] = struct{}{}
		}
		for _, statement := range statements {
			switch stmt := statement.(type) {
			case *tree.CreateTable:
				record(&stmt.Table)
			case *tree.CreateView:
				record(stmt.Name)
			}
		}
	}

	// mo_catalog: exactly what createTablesInMoCatalogOfGeneralTenant2
	// executes for each new account.
	for _, sql := range createSqls {
		if isSysOnlyCatalogRelationSQL(sql) {
			continue
		}
		collect(sql)
	}
	// system and system_metrics: the account-visible trace and metric
	// relations each account is initialized with.
	for _, sql := range motrace.GetSchemaForAccount(context.Background(), sysAccountName) {
		collect(sql)
	}
	for _, sql := range mometric.GetSchemaForAccount(context.Background(), sysAccountName) {
		collect(sql)
	}
	// Successful account creation always installs the current definition set.
	for _, sql := range sysview.InitInformationSchemaSysTables {
		collect(sql)
	}
	for _, sql := range sysview.InitMysqlSysTables {
		collect(sql)
	}
	return provisioned
}

// publicationTargetAccountIDs returns the accounts that may subscribe to the
// publication being created or altered.
func publicationTargetAccountIDs(accounts map[int32]*pubsub.AccountInfo) []uint32 {
	if len(accounts) == 0 {
		return nil
	}
	targets := make([]uint32, 0, len(accounts))
	for accountId := range accounts {
		targets = append(targets, uint32(accountId))
	}
	return targets
}

// publicationAccountsReduceOnly reports whether an ALTER's final target set
// only removes authorization: every remaining account was already a
// subscriber, so the change cannot expose the published views to a subscriber
// that could not resolve them. finalAccountNamesStr is the ALTER's final
// account marker: switching to ACCOUNT ALL extends subscription rights to
// accounts created after the change, so ALL always counts as an expansion -
// even when the explicit list already names every existing account and the
// account maps compare equal.
func publicationAccountsReduceOnly(
	finalAccountNamesStr string,
	newSubAccounts, oldSubAccounts map[int32]*pubsub.AccountInfo,
) bool {
	if finalAccountNamesStr == pubsub.AccountAll {
		return false
	}
	for accountId := range newSubAccounts {
		if _, wasSubscriber := oldSubAccounts[accountId]; !wasSubscriber {
			return false
		}
	}
	return true
}

func isPublicationSystemDatabase(dbName string) bool {
	if dbName == "" {
		return false
	}
	_, ok := sysDatabases[strings.ToLower(dbName)]
	return ok
}

// publicationTargetAnyGeneralAccount marks the target set of an ACCOUNT ALL
// publication: every account, including ones created after the publication,
// may subscribe. System-relation availability is then judged for a general
// account, so a view over a system-owned relation cannot be published to all
// accounts while no general account exists and only later be revealed broken.
const publicationTargetAnyGeneralAccount = math.MaxUint32

// isPublicationSharedSystemRelation reports whether a relation is a system
// relation shared across accounts: the binder binds cluster relations and the
// switch-to-sys system relations through the system account even when a
// general account owns the view, so their persisted dependency account is the
// system account for every publisher. Such a relation is published through the
// system-database availability rule, not the account identity check.
func isPublicationSharedSystemRelation(database, relation string) bool {
	if database == "" {
		return false
	}
	return isClusterTable(database, relation) || ShouldSwitchToSysAccount(database, relation)
}

// publicationViewRelationRefs returns the direct relations of one published
// view. Views created since dependency snapshots were persisted carry their
// binder-resolved dependencies; older persisted definitions fall back to
// parsing the view SQL with the same CTE-aware collector used by database
// clone, so aliases and CTE names are never reported as catalog relations.
// The statement is parsed on both paths because dependency snapshots do not
// record SQL qualification. DDL still rejects same-database qualified names.
// For an already admitted subscription, only a current explicit member may
// be read through such a name; the normal dependency checks still apply.
func publicationViewRelationRefs(
	ctx context.Context,
	viewDef string,
	dbName string,
	sourceAccountID uint32,
	viewName string,
	sessionLowerCaseTableNames int64,
	sub *plan.SubscriptionMeta,
) ([]publicationRelationRef, error) {
	var subscriptionName string
	if sub != nil {
		subscriptionName = sub.SubName
	}
	var viewData plan.ViewData
	if err := json.Unmarshal([]byte(viewDef), &viewData); err != nil {
		return nil, err
	}
	parsedRefs, err := parsePublicationViewRelationRefs(ctx, &viewData, dbName, viewName, sessionLowerCaseTableNames, subscriptionName)
	if err != nil {
		return nil, err
	}
	for _, ref := range parsedRefs {
		if ref.qualified && ref.database == dbName && (sub == nil || !pubsub.InSubMetaTables(sub, ref.relation)) {
			return nil, publicationViewScopeError(ctx, subscriptionName, viewName,
				"table-level publication for database '%s' cannot publish view '%s': view references relation '%s.%s' with a qualified name, which its subscriber accounts cannot resolve",
				dbName, viewName, ref.database, ref.relation)
		}
	}
	if viewData.Dependencies == nil {
		return parsedRefs, nil
	}
	refs := make([]publicationRelationRef, 0, len(viewData.Dependencies))
	for _, dependency := range viewData.Dependencies {
		refs = append(refs, publicationRelationRef{
			database: dependency.DatabaseName,
			relation: dependency.RelationName,
			foreign: dependency.SubscriptionName != "" ||
				dependency.PublisherAccount != 0 ||
				dependency.Snapshot != nil ||
				dependency.SnapshotName != "" ||
				(dependency.AccountID != sourceAccountID &&
					!isPublicationSharedSystemRelation(dependency.DatabaseName, dependency.RelationName)),
		})
	}
	return refs, nil
}

// publicationViewScopeError is for a definition known to violate the scope
// rules, not for failures while attempting to check the definition.
func publicationViewScopeError(ctx context.Context, subscriptionName, viewName, format string, args ...any) error {
	if subscriptionName != "" {
		return moerr.NewBadView(ctx, subscriptionName, viewName)
	}
	return moerr.NewInternalErrorf(ctx, format, args...)
}

// collectViewRelationRefs walks ordinary relation dependencies, including
// referenced CTEs. Restore uses this for scheduling local views. Publication
// additionally observes expressions to enforce its restrictions.
func collectViewRelationRefs(
	ctx context.Context,
	viewData *plan.ViewData,
	dbName string,
	viewName string,
	sessionLowerCaseTableNames int64,
	visitExpr func(tree.Expr),
) ([]publicationRelationRef, error) {
	// The parse mode is the resolution context of the whole walk chain: the
	// creation-time mode recorded by the binder when it persisted the
	// definition, and for rows stored before that field existed the
	// validating session's own mode - the same instance-global value the DDL
	// session and every subscriber session resolve identifier case with.
	lowerCaseTableNames := sessionLowerCaseTableNames
	if viewData.LowerCaseTableNames != nil {
		lowerCaseTableNames = *viewData.LowerCaseTableNames
	}
	parserSQLMode := legacyViewParserSQLModeForRestore
	if viewData.SQLMode != nil {
		parserSQLMode = *viewData.SQLMode
	}
	// Unqualified references inside a view bind to the database that was
	// current when the view was created, exactly like the persisted binder.
	defaultDatabase := viewData.DefaultDatabase
	if defaultDatabase == "" {
		defaultDatabase = dbName
	}

	statements, err := parsers.ParseWithSQLMode(
		ctx, dialect.MYSQL, viewData.Stmt, lowerCaseTableNames, parserSQLMode)
	if err != nil {
		return nil, err
	}
	defer freeStatements(statements)
	if len(statements) != 1 {
		return nil, moerr.NewParseError(ctx, "persisted View must contain one statement")
	}
	var source *tree.Select
	switch statement := statements[0].(type) {
	case *tree.CreateView:
		source = statement.AsSource
	case *tree.AlterView:
		source = statement.AsSource
	default:
		return nil, moerr.NewParseError(ctx, "persisted View statement is not CREATE/ALTER VIEW")
	}

	// The collector must stay fail closed: a statement form the shared walker
	// cannot audit, or a rewrite conflict, rejects the publication instead of
	// accepting a view whose relations were never validated.
	collector := publicationViewRefCollector{
		defaultDatabase: defaultDatabase,
		refs:            make([]publicationRelationRef, 0, 4),
	}
	remap := remapDbContext{
		lowerCaseTableNames: lowerCaseTableNames,
		unsupported:         &collector.unsupported,
		err:                 &collector.walkErr,
		collectTableName:    collector.collect,
		enterCTEs:           publicationCTEMember{collector: &collector}.enterCTEs,
		visitExpr:           visitExpr,
	}
	remapDbInSelect(source, remap)
	// WITH members the statement referenced are walked after the whole
	// statement has been traversed: usage can surface anywhere inside it,
	// including derived tables and subqueries.
	for len(collector.pending) > 0 {
		cte := collector.pending[0]
		collector.pending = collector.pending[1:]
		remapDbInStmt(cte.Stmt, collector.declRemap[cte])
	}
	if collector.walkErr != nil {
		return nil, collector.walkErr
	}
	if collector.unsupported {
		return nil, moerr.NewInternalErrorf(ctx,
			"cannot validate the relations of view '%s': its statement contains a form the dependency walker does not support",
			viewName)
	}
	return collector.refs, nil
}

func parsePublicationViewRelationRefs(
	ctx context.Context,
	viewData *plan.ViewData,
	dbName string,
	viewName string,
	sessionLowerCaseTableNames int64,
	subscriptionName string,
) ([]publicationRelationRef, error) {
	var functions publicationViewFunctions
	refs, err := collectViewRelationRefs(ctx, viewData, dbName, viewName, sessionLowerCaseTableNames, functions.observeExpr)
	if err != nil {
		return nil, err
	}
	if len(functions.sequenceFunctions) > 0 {
		// Sequence functions resolve their argument at execution time in the
		// executing account (baseBinder defers them past binding), and
		// sequence objects are never routed through a subscription, so a
		// published view calling one would subscribe successfully and fail
		// on every query. Detection is a pure syntax walk: the validation
		// never executes the function, so it can never consume a sequence
		// value.
		return nil, publicationViewScopeError(ctx, subscriptionName, viewName,
			"table-level publication for database '%s' cannot publish view '%s': it calls sequence function '%s', and sequence objects do not resolve through subscriptions",
			dbName, viewName, functions.sequenceFunctions[0])
	}
	if len(functions.tableFunctions) > 0 {
		// Table functions that resolve a source relation from their arguments
		// bind that relation through the executing account - table_changes
		// through the compiler context at bind time, metadata_scan and
		// table_stats through the engine at execution time - so the subscriber
		// re-resolves it in its own account, through the subscription, and the
		// function fails there: table_changes is rejected by its own binder,
		// while the runtime scanners open the publisher's database name in the
		// subscriber's catalog where it does not exist (or silently names a
		// same-named subscriber database instead). Neither failure is recoverable
		// by including the base relations: the planner gives these functions
		// static schemas and captures no source dependency, so the scope
		// validator would otherwise admit a permanently unqueryable view after
		// publication and subscription creation both succeed. Reject the call
		// before any catalog write.
		return nil, publicationViewScopeError(ctx, subscriptionName, viewName,
			"table-level publication for database '%s' cannot publish view '%s': it reads table function '%s', which resolves its source through the executing account and does not operate through subscriptions",
			dbName, viewName, functions.tableFunctions[0])
	}
	if len(functions.relationResolvingFunctions) > 0 {
		// The scalar relation-resolving builtins freeze their source as string
		// literals of the stored definition and resolve it only at execution,
		// through the executing account's engine context (func_mo.go's
		// e.Database(dbStr, ...)): the publisher-and-subscriber names never
		// meet, so a published view admitting this scope is permanently broken
		// from the subscription - every subscriber query either fails its
		// database lookup ("database ... not found") or, when the subscriber
		// owns a same-named database, silently reads the subscriber's own
		// catalog instead of the publisher's relation. No dependency is
		// captured - the literals never appear as relation references - so
		// including the base relations proves nothing. Reject the call before
		// any catalog write.
		return nil, publicationViewScopeError(ctx, subscriptionName, viewName,
			"table-level publication for database '%s' cannot publish view '%s': it calls function '%s', which resolves its source relation through the executing account and does not operate through subscriptions",
			dbName, viewName, functions.relationResolvingFunctions[0])
	}
	return refs, nil
}

// isPublicationSequenceFunction reports whether name is one of the public
// sequence functions whose argument the binder resolves at execution time.
func isPublicationSequenceFunction(name string) bool {
	switch name {
	case "nextval", "currval", "setval":
		return true
	default:
		return false
	}
}

// isPublicationIncompatibleTableFunction reports whether name is one of the
// table functions that resolve a catalog relation from their own arguments
// through the executing account. table_changes resolves (database, table)
// string literals through the compiler context while binding, so the
// publisher-side probe captures the relation as a dependency; metadata_scan
// and table_stats hand their (source, column) string literals to the
// function operator, which opens that relation through the executing
// account's engine only at execution, after binding exposed a static schema
// and captured no dependency. A subscriber replaying the stored definition
// re-resolves the argument inside its own account, where the source routes
// through the subscription - and the function fails there, in its own binder
// (table_changes) or at its first runtime lookup (metadata_scan,
// table_stats). Only relation-resolving table functions belong here: any
// execution account sees the same result for literal-driven ones (json_table,
// generate_series, unnest, ...) and account-local ones bind identically on
// the subscriber side. Extend this set when a new table function switches to
// argument-resolved sources.
func isPublicationIncompatibleTableFunction(name string) bool {
	switch name {
	case "table_changes", "mo_index_stats":
		// These binders resolve (database, table) string literals through the
		// executing account and reject subscription sources.
		return true
	case "metadata_scan":
		// buildMetadataScan exposes a static schema without source
		// validation; the executor opens (database, table) of the first
		// argument through the executing account's engine, where a
		// subscriber account does not hold the publisher's database.
		return true
	case "table_stats":
		// buildTableStats exposes a static schema without source
		// validation; the executor resolves the table path of the first
		// argument through the executing account at runtime.
		return true
	default:
		return false
	}
}

// isPublicationRelationResolvingScalarFunction reports whether name is one of
// the scalar builtins that resolve a catalog relation from their own string
// literal arguments at execution time. mo_table_rows, mo_table_size,
// mo_table_col_max and mo_table_col_min all call the engine's
// e.Database(proc.Ctx, dbStr, ...) with the executing account's context
// (pkg/sql/plan/function/func_mo.go), and internal_auto_increment does the
// same for its database and table literals
// (pkg/sql/plan/function/auto_increase.go): the literals of a stored
// definition stay frozen through the subscriber's replay, so every subscriber
// query either fails the database lookup or - when the subscriber owns a
// same-named database - silently reads the subscriber's own catalog instead
// of the published relation (with internal_auto_increment the wrong source is
// observable as the subscriber's own auto-increment counter, not the
// publisher's). No catalog relation reference is ever captured for these
// calls, so the view's dependency list cannot speak for them and no
// membership can repair the subscription. internal_auto_increment is
// registered volatile, so no eager fold of a marked probe can execute it;
// its defect is purely the executing-account source resolution.
//
// mo_ctl belongs here as a whole despite being an administration dispatch.
// Its table-extra command resolves a frozen 'database.table' parameter through
// the executing account's engine
// (pkg/sql/plan/function/ctl/cmd_table_extra.go), and the mo_ctl access gate
// (pkg/sql/plan/function/ctl/ctl.go's verifyMoCtlAccess) only stops non-sys
// accounts: it requires the sys account with the moadmin role, and that exact
// identity can subscribe to an ordinary account's publication - 'account sys'
// is a legal account-list entry and the sys moadmin passes the same gate at
// execution. For a sys subscriber the frozen literal therefore executes and
// silently reads the sys account's own same-named relation or fails its
// executing-account lookup, while every ordinary subscriber fails the access
// gate; MoCtl additionally refuses row-correlated evaluation (its const-args
// length guard), so no subscription audience can rely on any published
// mo_ctl view - a wrong-source read for one account class, a stable failure
// for the rest. Extend this set when a new scalar builtin switches to
// argument-resolved sources or gains an account-gated executing-account
// catalog open like these. The other internal_* names are pure literal
// metadata helpers that never open a relation and stay publishable.
func isPublicationRelationResolvingScalarFunction(name string) bool {
	switch name {
	case "mo_table_rows", "mo_table_size", "mo_table_col_max", "mo_table_col_min",
		"internal_auto_increment", "mo_ctl":
		return true
	default:
		return false
	}
}

// publicationViewRefCollector walks the CTE declarations referenced by a stored view.
type publicationViewRefCollector struct {
	defaultDatabase string
	refs            []publicationRelationRef
	// pending holds WITH members the statement referenced whose bodies have
	// not been walked yet.
	pending     []*tree.CTE
	visited     map[*tree.CTE]struct{}
	declRemap   map[*tree.CTE]remapDbContext
	walkErr     error
	unsupported bool
}

type publicationViewFunctions struct {
	// sequenceFunctions records the sequence functions the statement calls.
	// The binder resolves their argument at execution time in the executing
	// account, so they can never bind inside a subscription and are rejected
	// by the publication scope validator.
	sequenceFunctions []string
	// tableFunctions records the relation-resolving table functions the
	// statement reads (FROM-position calls such as table_changes,
	// metadata_scan and table_stats). The subscriber re-resolves their source
	// in its own account - at bind time or at execution time - where the
	// function cannot operate through the subscription, so the validator
	// rejects the view before any catalog write.
	tableFunctions []string
	// relationResolvingFunctions records the scalar relation-resolving
	// builtins the statement calls (mo_table_rows, mo_table_size,
	// mo_table_col_max, mo_table_col_min, internal_auto_increment, and the
	// mo_ctl administration dispatch). Their source is frozen as string
	// literals and resolved at execution through the executing account, so
	// a subscriber either fails the lookup or silently reads its own
	// same-named catalog - the validator rejects the view before any catalog
	// write.
	relationResolvingFunctions []string
}

// observeExpr receives every expression node the shared walker reaches.
func (c *publicationViewFunctions) observeExpr(expr tree.Expr) {
	if function, ok := expr.(*tree.FuncExpr); ok && function.FuncName != nil {
		name := strings.ToLower(function.FuncName.Origin())
		if isPublicationSequenceFunction(name) &&
			!slices.Contains(c.sequenceFunctions, name) {
			c.sequenceFunctions = append(c.sequenceFunctions, name)
		}
		// A table function's FROM-position call reaches this walk as the
		// function expression the shared table-expr walker descends into -
		// no valid view can call one as a scalar expression, since the
		// registry only binds relation-resolving names in FROM.
		if isPublicationIncompatibleTableFunction(name) &&
			!slices.Contains(c.tableFunctions, name) {
			c.tableFunctions = append(c.tableFunctions, name)
		}
		// The scalar relation-resolving builtins reach this walk in any
		// expression position: their source is string literals, so no
		// relation reference is collected anywhere else.
		if isPublicationRelationResolvingScalarFunction(name) &&
			!slices.Contains(c.relationResolvingFunctions, name) {
			c.relationResolvingFunctions = append(c.relationResolvingFunctions, name)
		}
	}
}

// collect classifies one catalog relation reference.
func (c *publicationViewRefCollector) collect(name *tree.TableName) {
	database := c.defaultDatabase
	if name.ExplicitSchema {
		database = string(name.SchemaName)
	} else if string(name.ObjectName) == "dual" {
		// The planner binds unqualified dual to a value scan instead of
		// resolving a catalog relation.
		return
	}
	c.refs = append(c.refs, publicationRelationRef{
		database:  database,
		relation:  string(name.ObjectName),
		foreign:   name.AtTsExpr != nil,
		qualified: name.ExplicitSchema,
	})
}

func (c *publicationViewRefCollector) markUsed(cte *tree.CTE) {
	if c.visited == nil {
		c.visited = make(map[*tree.CTE]struct{})
	}
	if _, done := c.visited[cte]; done {
		return
	}
	// Mark visited up front: a recursive CTE references itself, and its body
	// must be walked exactly once.
	c.visited[cte] = struct{}{}
	c.pending = append(c.pending, cte)
}

// A member's later siblings also mask names in nested SELECTs inside its body.
type publicationCTEMember struct {
	collector *publicationViewRefCollector
	positions map[string]int
	index     int
}

func (member publicationCTEMember) enterCTEs(w *tree.With, outer remapDbContext) remapDbContext {
	c := member.collector
	if c.declRemap == nil {
		c.declRemap = make(map[*tree.CTE]remapDbContext)
	}
	key := func(name string) string {
		return tree.NewCStr(name, outer.lowerCaseTableNames).Compare()
	}
	positions := make(map[string]int, len(w.CTEs))
	for i, cte := range w.CTEs {
		if cte != nil && cte.Name != nil && cte.Name.Alias != "" {
			positions[key(string(cte.Name.Alias))] = i
		}
	}

	// The main query sees the whole block. Each body sees its predecessors
	// and, for WITH RECURSIVE, itself. An ordinary self-name searches outward.
	scopeFor := func(visible int, active publicationCTEMember) remapDbContext {
		scope := outer
		scope.enterCTEs = active.enterCTEs
		scope.collectTableName = func(name *tree.TableName) {
			if name.ExplicitSchema || name.ObjectName == "dual" {
				c.collect(name)
				return
			}
			k := key(string(name.ObjectName))
			if i, ok := active.positions[k]; ok && i > active.index {
				c.collect(name)
				return
			}
			if i, ok := positions[k]; ok && i < visible {
				c.markUsed(w.CTEs[i])
				return
			}
			outer.collectTableName(name)
		}
		return scope
	}

	for _, i := range positions {
		visible := i
		if w.IsRecursive {
			visible++
		}
		c.declRemap[w.CTEs[i]] = scopeFor(visible, publicationCTEMember{c, positions, i})
	}
	return scopeFor(len(w.CTEs), member)
}
