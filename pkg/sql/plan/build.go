// Copyright 2021 - 2022 Matrix Origin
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

package plan

import (
	"context"
	"reflect"
	gotrace "runtime/trace"
	"slices"
	"strings"
	"time"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/collation"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/defines"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	sqliceberg "github.com/matrixorigin/matrixone/pkg/sql/iceberg"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function"
	v2 "github.com/matrixorigin/matrixone/pkg/util/metric/v2"
)

// BindIndexMaintenanceView resolves a consumed view and all nested view/UDF
// definitions without optimizing or executing any resulting query plan.
func BindIndexMaintenanceView(ctx CompilerContext, stmt *tree.Select) error {
	if ctx == nil || stmt == nil || !defines.IsIndexMaintenanceViewBinding(ctx.GetContext()) {
		return moerr.NewInvalidInputNoCtx("invalid index maintenance view probe")
	}
	_, err := planWithGraphRetry(ctx, func() (struct{}, error) {
		return struct{}{}, bindIndexMaintenanceView(ctx, stmt)
	})
	return err
}

func bindIndexMaintenanceView(ctx CompilerContext, stmt *tree.Select) error {
	builder := NewQueryBuilder(plan.Query_SELECT, ctx, false, true)
	builder.zeroScalarPolicy = zeroScalarValidateOnly
	bindCtx := NewBindContext(builder, nil)
	if IsSnapshotValid(ctx.GetSnapshot()) {
		bindCtx.snapshot = ctx.GetSnapshot()
	}
	builder.parseOptimizeHints()
	if _, err := builder.bindSelect(stmt, bindCtx, true); err != nil {
		return err
	}
	ctx.SetViews(bindCtx.views)
	return nil
}

func bindAndOptimizeSelectQuery(stmtType plan.Query_StatementType, ctx CompilerContext, stmt *tree.Select, isPrepareStmt bool, skipStats bool) (*Plan, error) {
	return bindAndOptimizeSelectQueryWithValidator(stmtType, ctx, stmt, isPrepareStmt, skipStats, nil)
}

// isPublicationScopeProbeSelect reports whether the statement is the
// publication binding probe itself: a top-level SELECT with a literal LIMIT 0.
// This is the same subscription-scope probe the frontend generates and
// dispatches bind-only under the defines.PublicationViewBinding marker, and it
// is the only front-end statement of that shape. Catalogue reads the planner
// nests while binding the probe (which also execute under the marker) carry no
// top-level LIMIT 0 and must keep the ordinary optimized build and the
// execution pipeline after it.
func isPublicationScopeProbeSelect(stmt *tree.Select) bool {
	if stmt.Limit == nil || stmt.Limit.Count == nil {
		return false
	}
	count, ok := stmt.Limit.Count.(*tree.NumVal)
	return ok && count.String() == "0"
}

func bindAndOptimizeSelectQueryWithValidator(
	stmtType plan.Query_StatementType,
	ctx CompilerContext,
	stmt *tree.Select,
	isPrepareStmt bool,
	skipStats bool,
	validate func(*Query) error,
) (*Plan, error) {
	return bindAndOptimizeSelectQueryWithValidatorAndCapture(
		stmtType, ctx, stmt, isPrepareStmt, skipStats, validate, nil, false, "", zeroScalarExecutable, nil, false, nil,
	)
}

func bindAndOptimizeSelectQueryWithValidatorAndCapture(
	stmtType plan.Query_StatementType,
	ctx CompilerContext,
	stmt *tree.Select,
	isPrepareStmt bool,
	skipStats bool,
	validate func(*Query) error,
	capture func(*BindContext),
	restoreViewMySQLSpecialTypes bool,
	persistedViewTarget string,
	zeroScalarPolicy zeroScalarPolicy,
	planningInput *PlanningInput,
	standaloneSelect bool,
	// rootExecutableSelect is the genuinely owning statement identity when
	// this binding IS the frontend/executor route (BuildPlan's direct and
	// parenthesized SELECT entries), and nil for every non-owning internal
	// consumer (recursive EXPLAIN/DCL helpers, view/CTAS inference, restore
	// probes). The pagination wrap exempts exactly the threaded identity's
	// own Ep; a nil keeps the wrap's strict nested-Ep decline.
	rootExecutableSelect *tree.Select,
) (*Plan, error) {
	start := time.Now()
	defer func() {
		v2.TxnStatementBuildSelectHistogram.Observe(time.Since(start).Seconds())
	}()

	builder := NewQueryBuilder(stmtType, ctx, isPrepareStmt, true)
	defer builder.finishPlanningInput()
	if planningInput.claim(stmt) && ProcessAllowsIndexObservation(ctx.GetProcess()) && samePlanningCompiler(planningInput.owner, ctx) {
		builder.planningInput = planningInput
	}
	builder.sqlCalcFoundRows = selectHasSQLCalcFoundRows(stmt)
	builder.persistedViewTarget = persistedViewTarget
	builder.sessionSelectLimitMayStopEarly = sessionSelectLimitMayStopEarly(
		ctx, stmt, builder.isReusablePlan(),
	)
	bindCtx := NewBindContext(builder, nil)
	// Only the persisted definition's entry block may install its resolver.
	// NewBindContext is also used for other, independently bound View bodies.
	if captureCtx, ok := ctx.(*viewDependencyCaptureContext); ok {
		if stored, ok := captureCtx.CompilerContext.(*viewRegenerationContext); ok {
			bindCtx.publishedViewSubscription = stored.publishedViewSubscription
			bindCtx.publishedViewInPublisherCatalog = stored.publishedViewInPublisherCatalog
			if stored.publishedViewSource != nil {
				bindCtx.defaultDatabase = stored.defaultDatabase
				bindCtx.publishedViewSource = stored.publishedViewSource
			}
		}
	}
	builder.zeroScalarPolicy = zeroScalarPolicy
	bindCtx.restoreViewMySQLSpecialTypes = restoreViewMySQLSpecialTypes
	if capture != nil {
		bindCtx.captureViewStarExpansion = true
		bindCtx.expandedSelectLists = make(map[*tree.SelectClause]tree.SelectExprs)
	}
	if IsSnapshotValid(ctx.GetSnapshot()) {
		bindCtx.snapshot = ctx.GetSnapshot()
	}
	// The physical ROLLUP selector is needed while binding the query block.
	// createQuery parses the same setting again for the optimizer passes.
	builder.parseOptimizeHints()

	// The executable export owner enters ONLY here, at the initial bind of
	// the statement the frontend actually routed; every nested bindSelect
	// recursion below threads the neutral nil. A threaded identity that is
	// not this very statement carries no authority at all.
	if rootExecutableSelect != nil && rootExecutableSelect != stmt {
		rootExecutableSelect = nil
	}
	rootId, err := builder.bindSelect(stmt, bindCtx, true, rootExecutableSelect)
	if err != nil {
		return nil, err
	}
	builder.collectOriginalIndexOwner(rootId)
	if err = builder.bindPreparedPredicateDiagnostics(); err != nil {
		return nil, err
	}
	builder.finalizeCTEIdentity(rootId)
	builder.skipStats = skipStats
	// Shared-computation rewrites happen before createQuery, so parse the
	// service-level rollback hint before entering either rewrite.
	builder.parseOptimizeHints()
	if !builder.sharedComputationDisabled() {
		rootId = builder.shareCorrelatedAggregateInputs(rootId)
		rootId = builder.reuseMultiReferenceCTEs(rootId)
		rootId = builder.sharePendingGroupingSetInputs(rootId)
	}
	ctx.SetViews(bindCtx.views)
	if capture != nil {
		capture(bindCtx)
	}

	builder.qry.Steps = append(builder.qry.Steps, rootId)
	if validate != nil {
		if err = validate(builder.qry); err != nil {
			return nil, err
		}
	}
	if defines.IsPublicationViewBinding(ctx.GetContext()) && isPublicationScopeProbeSelect(stmt) {
		// Publication scope validation (#27767) stops at the metadata
		// boundary: the bound tree already proves every published relation,
		// column and function of the stored definitions binds against the
		// validating transaction. Everything after binding is the optimizer
		// proper - createQuery's rewrites fold and eagerly evaluate constant
		// expressions (foldTableScanFilters runs ConstantFold on WHERE
		// predicates, pushdownLimitToTableScan and pruneColumns expect folded
		// constants), so a side-effect function of a published view, such as
		// enable_fault_injection(), could execute during validation. The
		// subscriber's own query compiles through createQuery as usual; the
		// probe discards its plan and reads only the binding result, so the
		// bound query is returned without running any rewrite.
		//
		// Only the probe statement takes this branch. The catalogue reads the
		// planner nests while binding it (the mo_columns identity read of the
		// LIMIT 0 shortcut among them) also execute under the marker, but they
		// must compile, run and stream rows through the ordinary pipeline: a
		// bound-only build of their join would reach the execution compiler
		// unrewritten and panic. The literal top-level LIMIT 0 is the same
		// discrimination the frontend dispatch uses.
		return &Plan{
			Plan: &plan.Plan_Query{
				Query: builder.qry,
			},
		}, nil
	}
	retainResultColumnPrimaryIndexes(builder.qry)
	query, err := builder.optimizeQuery(standaloneSelect)
	if err != nil {
		return nil, err
	}
	return &Plan{
		Plan: &plan.Plan_Query{
			Query: query,
		},
	}, err
}

func sessionSelectLimitMayStopEarly(
	ctx CompilerContext,
	stmt *tree.Select,
	isPrepareStmt bool,
) bool {
	if ctx == nil || stmt == nil || stmt.IsPerform || selectHasExplicitTopLevelLimit(stmt) {
		return false
	}
	proc := ctx.GetProcess()
	if proc == nil || proc.Base == nil || !proc.Base.SessionInfo.ApplySQLSelectLimit ||
		proc.GetResolveVariableFunc() == nil {
		return false
	}
	// A prepared plan resolves this dynamic session variable at every EXECUTE;
	// even an unlimited value during PREPARE is not a proof for later runs.
	if isPrepareStmt {
		return true
	}
	value, err := ctx.ResolveVariable(SQLSelectLimitVariable, true, false)
	if err != nil {
		return true
	}
	limit, ok := value.(uint64)
	return !ok || limit != ^uint64(0)
}

func bindAndOptimizeInsertQuery(ctx CompilerContext, stmt *tree.Insert, isPrepareStmt bool, skipStats bool) (*Plan, error) {
	start := time.Now()
	defer func() {
		v2.TxnStatementBuildInsertHistogram.Observe(time.Since(start).Seconds())
	}()

	builder := NewQueryBuilder(plan.Query_INSERT, ctx, isPrepareStmt, true)
	builder.zeroScalarPolicy = zeroScalarRetainOnly
	builder.parseOptimizeHints()
	bindCtx := NewBindContext(builder, nil)
	if IsSnapshotValid(ctx.GetSnapshot()) {
		bindCtx.snapshot = ctx.GetSnapshot()
	}
	if err := validateReturningSyntax(builder, stmt); err != nil {
		return nil, err
	}
	// These DML plans do not route a named partition subset. Do not
	// silently plan a write against every partition of the table.
	if !stmt.Overwrite && len(stmt.PartitionNames) != 0 {
		return nil, moerr.NewNotSupported(ctx.GetContext(), "INSERT with explicit PARTITION selection")
	}
	builder.returningRequested = stmt.HasReturning()

	rootId, err := builder.bindInsert(stmt, bindCtx)
	if err != nil {
		if stmt.HasReturning() {
			if feature := returningFallbackFeature(err, "legacy INSERT path"); feature != "" {
				return nil, returningNotSupported(builder, feature)
			}
		}
		// Strict keyless ODKU and ordinary internal inserts retain their legacy
		// write path. Keyless IGNORE applies row constraints on the modern path.
		if !stmt.HasReturning() && moerr.IsMoErrCode(err, moerr.ErrUnsupportedDML) &&
			((len(stmt.GetOnDuplicateUpdate()) == 0 && !stmt.IsIgnore()) ||
				err.Error() == noPkOnDupUpdateMsg ||
				(stmt.IsIgnore() &&
					len(stmt.GetOnDuplicateUpdate()) == 0 &&
					err.Error() == externalTableUnsupportedDMLMsg)) {
			return buildInsert(stmt, ctx, false, isPrepareStmt)
		}
		return nil, err
	}
	ctx.SetViews(bindCtx.views)

	builder.qry.Steps = append(builder.qry.Steps, rootId)
	if err = builder.appendReturningProjection(stmt.Returning, bindCtx); err != nil {
		return nil, err
	}
	builder.skipStats = skipStats
	query, err := builder.createQuery()
	if err != nil {
		return nil, err
	}

	// Append synchronous IVF/fulltext index maintenance (modern path, no legacy
	// fallback) from the materialized new-row image; no-op without such indexes.
	if err = builder.finishIrregularIndexMaintenance(query, bindCtx); err != nil {
		return nil, err
	}

	// Enforce foreign key constraints for the modern insert path. The child→parent
	// parent-existence check is row-scoped and in-plan for every conflict action:
	// plain INSERT / ON DUPLICATE KEY UPDATE assert over the materialized image (see
	// modernInsertFkCheckEnabled / appendForeignConstrantPlan), and INSERT IGNORE
	// drops the offending rows (see buildInsertIgnoreFkFilter). Only self-referencing
	// FKs still need a post-execution DetectSql, generated here for all of them.
	tblInfo, err := getDmlTableInfo(ctx, tree.TableExprs{stmt.Table}, nil, nil, "insert")
	if err != nil {
		return nil, err
	}
	if len(tblInfo.tableDefs) != 1 {
		return nil, moerr.NewInvalidInput(ctx.GetContext(), "INSERT requires one physical target table")
	}
	if len(tblInfo.tableDefs) == 1 && len(tblInfo.tableDefs[0].Fkeys) > 0 {
		// The in-plan child checks and self-reference DetectSqls depend on the
		// session's foreign_key_checks value. Keep prepared INSERT plans sensitive
		// even while checks are disabled, so a later EXECUTE rebuilds the plan
		// after either an OFF->ON or ON->OFF transition.
		query.HasForeignKeyAction = true

		enabled, err := IsForeignKeyChecksEnabled(ctx)
		if err != nil {
			return nil, err
		}
		if enabled {
			sqls, err := genSqlsForCheckFKSelfRefer(ctx.GetContext(), tblInfo.objRef[0].SchemaName,
				tblInfo.tableDefs[0].Name, tblInfo.tableDefs[0].Cols, tblInfo.tableDefs[0].Fkeys)
			if err != nil {
				return nil, err
			}
			query.DetectSqls = sqls
		}
	}

	return &Plan{
		Plan: &plan.Plan_Query{
			Query: query,
		},
	}, err
}

func bindAndOptimizeReplaceQuery(ctx CompilerContext, stmt *tree.Replace, isPrepareStmt bool, skipStats bool) (*Plan, error) {
	if len(stmt.PartitionNames) != 0 {
		return nil, moerr.NewNotSupported(ctx.GetContext(), "REPLACE with explicit PARTITION selection")
	}
	start := time.Now()
	defer func() {
		v2.TxnStatementBuildInsertHistogram.Observe(time.Since(start).Seconds())
	}()

	builder := NewQueryBuilder(plan.Query_INSERT, ctx, isPrepareStmt, true)
	builder.zeroScalarPolicy = zeroScalarRetainOnly
	builder.parseOptimizeHints()
	bindCtx := NewBindContext(builder, nil)
	if IsSnapshotValid(ctx.GetSnapshot()) {
		bindCtx.snapshot = ctx.GetSnapshot()
	}

	rootId, err := builder.bindReplace(stmt, bindCtx)
	if err != nil {
		// REPLACE is the one DML entry point with no legacy-planner fallback:
		// map the resolver's external-table fallback sentinel (raised for
		// writable external tables) to the user-facing error every other DML
		// kind produces, instead of leaking the internal signal to the client.
		if moerr.IsMoErrCode(err, moerr.ErrUnsupportedDML) {
			switch err.Error() {
			case icebergRowLevelDMLUnsupportedMsg:
				return nil, moerr.NewNotSupported(ctx.GetContext(), "Iceberg row-level DML is not implemented")
			case externalTableUnsupportedDMLMsg:
				return nil, moerr.NewInvalidInput(ctx.GetContext(), "cannot insert/update/delete from external table")
			}
		}
		return nil, err
	}
	ctx.SetViews(bindCtx.views)

	builder.qry.Steps = append(builder.qry.Steps, rootId)
	builder.skipStats = skipStats
	query, err := builder.createQuery()
	if err != nil {
		return nil, err
	}

	// Append synchronous IVF/fulltext index maintenance (delete the conflicting
	// rows' old entries + insert the new ones) from the materialized image; no-op
	// without such indexes. Fixes issue #25000.
	if err = builder.finishIrregularIndexMaintenance(query, bindCtx); err != nil {
		return nil, err
	}

	// Generate DetectSqls for self-referencing FK constraint checks.
	tblInfo, err := getDmlTableInfo(ctx, tree.TableExprs{stmt.Table}, nil, nil, "replace")
	if err != nil {
		return nil, err
	}
	// FK checks/actions are all disabled when foreign_key_checks is off, the
	// same way MySQL skips foreign-key enforcement. Gate every FK SQL below
	// (self-referencing checks, the RESTRICT pre-check, and the non-self
	// parent-side actions) under one guard so the behavior is consistent.
	fkChecksEnabled, err := IsForeignKeyChecksEnabled(ctx)
	if err != nil {
		return nil, err
	}
	if len(tblInfo.tableDefs) == 1 &&
		(len(tblInfo.tableDefs[0].Fkeys) > 0 || len(tblInfo.tableDefs[0].RefChildTbls) > 0) {
		// The presence or absence of DetectSqls depends on the session's
		// foreign_key_checks value. Keep the plan FK-sensitive even when the
		// variable is currently off, otherwise a cached plan built without the
		// checks could survive after they are enabled.
		query.HasForeignKeyAction = true
	}
	if fkChecksEnabled && len(tblInfo.tableDefs) == 1 {
		if len(tblInfo.tableDefs[0].RefChildTbls) > 0 {
			// Parent-side actions are part of the modern REPLACE plan. Keep a
			// marker solely for the optimistic-transaction fail-closed guard.
			query.DetectSqls = append(query.DetectSqls, "REPLACE_PARENT_PLAN:")
		}
		sqls, err := genSqlsForCheckFKSelfRefer(
			ctx.GetContext(),
			tblInfo.objRef[0].SchemaName,
			tblInfo.tableDefs[0].Name,
			tblInfo.tableDefs[0].Cols,
			tblInfo.tableDefs[0].Fkeys,
		)
		if err != nil {
			return nil, err
		}
		query.DetectSqls = append(query.DetectSqls, sqls...)

		// Generate pre-check SQLs for parent→child safety (RESTRICT).
		preCheckSqls, err := genPreCheckSqlsForReplaceFKSelfRefer(
			ctx.GetContext(),
			tblInfo.objRef[0].SchemaName,
			tblInfo.tableDefs[0].Name,
			tblInfo.tableDefs[0].Cols,
			tblInfo.tableDefs[0].Fkeys,
			stmt,
		)
		if err != nil {
			return nil, err
		}
		for _, sql := range preCheckSqls {
			query.DetectSqls = append(query.DetectSqls, "REPLACE_PARENT_CHK:"+sql)
		}
	}

	return &Plan{
		Plan: &plan.Plan_Query{
			Query: query,
		},
	}, err
}

func bindAndOptimizeLoadQuery(ctx CompilerContext, stmt *tree.Load, isPrepareStmt bool, skipStats bool) (*Plan, error) {
	// return buildLoad(stmt, ctx, isPrepareStmt)
	start := time.Now()
	defer func() {
		v2.TxnStatementBuildInsertHistogram.Observe(time.Since(start).Seconds())
	}()

	mcapParam, err := prepareMCAPLoadOptions(ctx.GetContext(), stmt)
	if err != nil {
		return nil, err
	}
	builder := NewQueryBuilder(plan.Query_INSERT, ctx, isPrepareStmt, true)
	bindCtx := NewBindContext(builder, nil)
	if IsSnapshotValid(ctx.GetSnapshot()) {
		bindCtx.snapshot = ctx.GetSnapshot()
	}

	if mcapParam != nil {
		if err = builder.bindMCAPLoad(stmt, mcapParam, bindCtx); err != nil {
			return nil, err
		}
	} else {
		rootId, err := builder.bindLoad(stmt, bindCtx)
		if err != nil {
			if moerr.IsMoErrCode(err, moerr.ErrUnsupportedDML) {
				return buildLoad(stmt, ctx, isPrepareStmt)
			}
			return nil, err
		}
		builder.qry.Steps = append(builder.qry.Steps, rootId)
	}
	ctx.SetViews(bindCtx.views)

	builder.skipStats = skipStats
	query, err := builder.createQuery()
	if err != nil {
		return nil, err
	}

	// Append synchronous IVF/fulltext index maintenance (modern path, no legacy
	// fallback) from the materialized new-row image; no-op without such indexes.
	if err = builder.finishIrregularIndexMaintenance(query, bindCtx); err != nil {
		return nil, err
	}

	return &Plan{
		Plan: &plan.Plan_Query{
			Query: query,
		},
	}, err
}

func bindAndOptimizeDeleteQuery(ctx CompilerContext, stmt *tree.Delete, isPrepareStmt bool, skipStats bool) (*Plan, error) {
	start := time.Now()
	defer func() {
		v2.TxnStatementBuildDeleteHistogram.Observe(time.Since(start).Seconds())
	}()
	if err := validateSingleTableDMLLimitOffset(ctx, "DELETE", stmt.Limit); err != nil {
		return nil, err
	}

	builder := NewQueryBuilder(plan.Query_DELETE, ctx, isPrepareStmt, true)
	builder.zeroScalarPolicy = zeroScalarRetainOnly
	bindCtx := NewBindContext(builder, nil)
	if IsSnapshotValid(ctx.GetSnapshot()) {
		bindCtx.snapshot = ctx.GetSnapshot()
	}
	if err := validateReturningSyntax(builder, stmt); err != nil {
		return nil, err
	}
	if len(stmt.PartitionNames) != 0 {
		return nil, moerr.NewNotSupported(ctx.GetContext(), "DELETE with explicit PARTITION selection")
	}
	builder.returningRequested = stmt.HasReturning()

	rootId, err := builder.bindDelete(ctx, stmt, bindCtx)
	if err != nil {
		if stmt.HasReturning() {
			if feature := returningFallbackFeature(err, "legacy DELETE path"); feature != "" {
				return nil, returningNotSupported(builder, feature)
			}
		}
		if !stmt.HasReturning() && moerr.IsMoErrCode(err, moerr.ErrUnsupportedDML) {
			if err.Error() == icebergRowLevelDMLUnsupportedMsg {
				return buildIcebergDeletePlan(stmt, ctx, isPrepareStmt)
			}
			return buildDelete(stmt, ctx, isPrepareStmt)
		}
		return nil, err
	}
	ctx.SetViews(bindCtx.views)

	builder.qry.Steps = append(builder.qry.Steps, rootId)
	if err = builder.appendReturningProjection(stmt.Returning, bindCtx); err != nil {
		return nil, err
	}
	builder.skipStats = skipStats
	query, err := builder.createQuery()
	if err != nil {
		return nil, err
	}
	if err = builder.finishIrregularIndexMaintenance(query, bindCtx); err != nil {
		return nil, err
	}
	return &Plan{
		Plan: &plan.Plan_Query{
			Query: query,
		},
	}, err
}

func bindAndOptimizeUpdateQuery(ctx CompilerContext, stmt *tree.Update, isPrepareStmt bool, skipStats bool) (*Plan, error) {
	start := time.Now()
	defer func() {
		v2.TxnStatementBuildUpdateHistogram.Observe(time.Since(start).Seconds())
	}()
	if err := validateMultiTableUpdateClauses(ctx, stmt); err != nil {
		return nil, err
	}
	if err := validateSingleTableDMLLimitOffset(ctx, "UPDATE", stmt.Limit); err != nil {
		return nil, err
	}

	builder := NewQueryBuilder(plan.Query_UPDATE, ctx, isPrepareStmt, true)
	builder.zeroScalarPolicy = zeroScalarRetainOnly
	bindCtx := NewBindContext(builder, nil)
	if IsSnapshotValid(ctx.GetSnapshot()) {
		bindCtx.snapshot = ctx.GetSnapshot()
	}
	if err := validateReturningSyntax(builder, stmt); err != nil {
		return nil, err
	}
	builder.returningRequested = stmt.HasReturning()

	dmlCtx := NewDMLContext()
	rootId, err := builder.bindUpdate(stmt, bindCtx, dmlCtx)
	if err != nil {
		route, reason, routedErr := classifyUpdatePlannerError(err)
		switch route {
		case updatePlannerSpecialized:
			recordUpdatePlannerRoute(route, reason, "selected")
			if stmt.HasReturning() {
				if reason == updateRouteReasonIceberg {
					return nil, returningNotSupported(builder, "Iceberg table")
				}
				return nil, returningNotSupported(builder, "specialized UPDATE path")
			}
			return buildIcebergUpdatePlan(stmt, ctx, isPrepareStmt)
		case updatePlannerRejected, updatePlannerUnknown:
			recordUpdatePlannerRoute(route, reason, "rejected")
			if stmt.HasReturning() {
				switch reason {
				case updateRouteReasonExternalTable:
					return nil, returningNotSupported(builder, "external table")
				case updateRouteReasonTableForm:
					return nil, returningNotSupported(builder, "internal table")
				}
			}
			return nil, routedErr
		}
		return nil, routedErr
	}
	ctx.SetViews(bindCtx.views)

	builder.qry.Steps = append(builder.qry.Steps, rootId)
	if err = builder.appendReturningProjection(stmt.Returning, bindCtx); err != nil {
		return nil, err
	}
	builder.skipStats = skipStats
	query, err := builder.createQuery()
	if err != nil {
		return nil, err
	}
	if err = builder.finishIrregularIndexMaintenance(query, bindCtx); err != nil {
		return nil, err
	}

	enabled, err := IsForeignKeyChecksEnabled(ctx)
	if err != nil {
		return nil, err
	}
	if enabled && query.HasForeignKeyAction {
		for i, tableDef := range dmlCtx.tableDefs {
			if len(dmlCtx.updateCol2Expr[i]) == 0 {
				continue
			}
			selfFkeys := make([]*plan.ForeignKeyDef, 0, len(tableDef.Fkeys))
			for _, fk := range tableDef.Fkeys {
				if fk.ForeignTbl == 0 {
					selfFkeys = append(selfFkeys, fk)
				}
			}
			if len(selfFkeys) == 0 {
				continue
			}
			sqls, genErr := genSqlsForCheckFKSelfRefer(
				ctx.GetContext(),
				dmlCtx.objRefs[i].SchemaName,
				tableDef.Name,
				tableDef.Cols,
				selfFkeys,
			)
			if genErr != nil {
				return nil, genErr
			}
			query.DetectSqls = append(query.DetectSqls, sqls...)
		}
	}
	recordUpdatePlannerRoute(updatePlannerModern, updateRouteReasonNone, "selected")
	return &Plan{
		Plan: &plan.Plan_Query{
			Query: query,
		},
	}, err
}

func buildExplainPlan(ctx CompilerContext, stmt tree.Statement, isPrepareStmt bool, planningInput *PlanningInput) (*Plan, error) {
	start := time.Now()
	defer func() {
		v2.TxnStatementBuildExplainHistogram.Observe(time.Since(start).Seconds())
	}()

	plan, err := BuildPlan(ctx, stmt, isPrepareStmt, planningInput)
	if err != nil {
		return nil, err
	}

	//if it is the plan of the EXECUTE, replace it by the plan generated by the PREPARE.
	//At the same time, replace the param var by the param val
	if plan.GetDcl() != nil && plan.GetDcl().GetExecute() != nil {
		execPlan := plan.GetDcl().GetExecute()
		replaced, _, err := ctx.InitExecuteStmtParam(execPlan)
		if err != nil {
			return nil, err
		}
		plan = replaced
	}

	// Ensure that the plan includes a query section
	query := plan.GetQuery()
	if query == nil {
		return nil, moerr.NewNotSupported(ctx.GetContext(), "the sql query plan does not support explain.")
	}
	if len(query.GetQueryPublicationReferences()) != 0 {
		return nil, moerr.NewNotSupported(ctx.GetContext(), "EXPLAIN for a query publication")
	}
	if err := CheckDMLRewriteExplain(ctx.GetContext(), query); err != nil {
		return nil, err
	}

	return plan, nil
}

func buildExplainAnalyze(ctx CompilerContext, stmt *tree.ExplainAnalyze, isPrepareStmt bool, planningInput *PlanningInput) (*Plan, error) {
	if err := validateExplainOptions(ctx.GetContext(), stmt.Options, "ANALYZE"); err != nil {
		return nil, err
	}
	return buildExplainPlan(ctx, stmt.Statement, isPrepareStmt, planningInput)
}

func buildExplainPhyPlan(ctx CompilerContext, stmt *tree.ExplainPhyPlan, isPrepareStmt bool, planningInput *PlanningInput) (*Plan, error) {
	if err := validateExplainOptions(ctx.GetContext(), stmt.Options, "PHYPLAN"); err != nil {
		return nil, err
	}
	return buildExplainPlan(ctx, stmt.Statement, isPrepareStmt, planningInput)
}

func validateExplainOptions(ctx context.Context, options []tree.OptionElem, mode string) error {
	seen := make(map[string]struct{}, len(options))
	formatJSON := false
	analyze := false
	phyplan := false
	check := false
	for _, option := range options {
		name := strings.ToLower(strings.TrimSpace(option.Name))
		if _, exists := seen[name]; exists {
			return moerr.NewInvalidInputf(ctx, "duplicate explain option '%s'", option.Name)
		}
		seen[name] = struct{}{}

		value := strings.Trim(strings.TrimSpace(option.Value), "'\"")
		switch name {
		case tree.FormatOption:
			formatJSON = strings.EqualFold(value, "JSON")
		case tree.AnalyzeOption:
			analyze = strings.EqualFold(value, "NULL") || strings.EqualFold(value, "TRUE")
		case tree.PhyPlanOption:
			phyplan = strings.EqualFold(value, "NULL") || strings.EqualFold(value, "TRUE")
		case tree.CheckOption:
			check = true
		}
	}
	if !formatJSON {
		return nil
	}
	if mode == "ANALYZE" || analyze {
		return moerr.NewNotSupported(ctx, "EXPLAIN ANALYZE FORMAT=JSON is not supported")
	}
	if mode == "PHYPLAN" || phyplan {
		return moerr.NewNotSupported(ctx, "EXPLAIN PHYPLAN FORMAT=JSON is not supported")
	}
	if check {
		return moerr.NewNotSupported(ctx, "EXPLAIN FORMAT=JSON does not support CHECK")
	}
	return nil
}

func selectHasExportParam(stmt tree.SelectStatement) bool {
	return selectTreeHasExportParam(reflect.ValueOf(stmt))
}

// selectTreeHasExportParam follows the complete parser tree because SELECT
// nodes can also be nested in CTEs, table expressions, and scalar predicates.
// The parser's expression visitor cannot be used here because Subquery.Accept
// is intentionally unimplemented.
func selectTreeHasExportParam(value reflect.Value) bool {
	if !value.IsValid() {
		return false
	}
	if value.Kind() == reflect.Interface || value.Kind() == reflect.Pointer {
		if value.IsNil() {
			return false
		}
		if value.CanInterface() {
			if selectStmt, ok := value.Interface().(*tree.Select); ok && selectStmt.Ep != nil {
				return true
			}
		}
		return selectTreeHasExportParam(value.Elem())
	}

	switch value.Kind() {
	case reflect.Struct:
		for i := 0; i < value.NumField(); i++ {
			if selectTreeHasExportParam(value.Field(i)) {
				return true
			}
		}
	case reflect.Slice, reflect.Array:
		for i := 0; i < value.Len(); i++ {
			if selectTreeHasExportParam(value.Index(i)) {
				return true
			}
		}
	}
	return false
}

func newUnsupportedExtensionError(ctx context.Context) error {
	return moerr.NewNotSupported(ctx, "extension statements are not supported in MatrixOne")
}

// BuildPlan forwards a single-attempt planning input only
// through the root SELECT and its transparent statement wrappers.
// BuildPlan is the general planning entry. It is deliberately
// export-ownership-neutral: recursive diagnostics (EXPLAIN/EXPLAIN ANALYZE
// and PHYPLAN), SHOW helpers, restore/CTAS inference, background and internal
// executors all reach this entry, so the pagination wrap never sees an
// executable Ep owner through them.
func BuildPlan(ctx CompilerContext, stmt tree.Statement, isPrepareStmt bool, planningInput *PlanningInput) (result *Plan, err error) {
	return buildPlan(ctx, stmt, isPrepareStmt, planningInput, nil)
}

// BuildPlanWithExecutionOwner carries the genuinely executable SELECT
// identity from the real frontend execution boundary (direct and prepared
// statement routes) so the pagination wrap exempts exactly that statement's
// own INTO OUTFILE Ep. Non-owning callers keep using BuildPlan.
func BuildPlanWithExecutionOwner(ctx CompilerContext, stmt tree.Statement, isPrepareStmt bool, planningInput *PlanningInput, execOwner *tree.Select) (result *Plan, err error) {
	return buildPlan(ctx, stmt, isPrepareStmt, planningInput, execOwner)
}

func buildPlan(ctx CompilerContext, stmt tree.Statement, isPrepareStmt bool, planningInput *PlanningInput, execOwner *tree.Select) (result *Plan, err error) {
	return planWithGraphRetry(ctx, func() (*Plan, error) {
		return buildPlanOnce(ctx, stmt, isPrepareStmt, planningInput, execOwner)
	})
}

func buildPlanOnce(ctx CompilerContext, stmt tree.Statement, isPrepareStmt bool, planningInput *PlanningInput, execOwner *tree.Select) (result *Plan, err error) {
	defer func() {
		if err == nil {
			err = plan.RequireLegacyCollations(result)
			if err != nil {
				result = nil
			}
		}
	}()
	start := time.Now()
	defer func() {
		v2.TxnStatementBuildPlanHistogram.Observe(time.Since(start).Seconds())
	}()
	_, task := gotrace.NewTask(context.TODO(), "plan.BuildPlan")
	defer task.End()
	if err = rejectSnapshotQualifiedWriteTarget(ctx, stmt); err != nil {
		return nil, err
	}
	switch stmt := stmt.(type) {
	case *tree.Select:
		if stmt.IsPerform && selectHasExportParam(stmt) {
			return nil, moerr.NewNotSupported(ctx.GetContext(), "PERFORM SELECT INTO OUTFILE")
		}
		queryPlan, err := bindAndOptimizeSelectQueryWithValidatorAndCapture(plan.Query_SELECT, ctx, stmt, isPrepareStmt, false, nil, nil, false, "", zeroScalarExecutable, planningInput, true, execOwner)
		if err != nil {
			return nil, err
		}
		applySQLSelectLimit(stmt, queryPlan)
		return queryPlan, nil
	case *tree.ParenSelect:
		queryPlan, err := bindAndOptimizeSelectQueryWithValidatorAndCapture(plan.Query_SELECT, ctx, stmt.Select, isPrepareStmt, false, nil, nil, false, "", zeroScalarExecutable, planningInput, true, execOwner)
		if err != nil {
			return nil, err
		}
		applySQLSelectLimit(stmt.Select, queryPlan)
		return queryPlan, nil
	case *tree.ExplainStmt:
		if err := validateExplainOptions(ctx.GetContext(), stmt.Options, ""); err != nil {
			return nil, err
		}
		queryPlan, err := buildExplainPlan(ctx, stmt.Statement, isPrepareStmt, planningInput)
		if err != nil {
			return nil, err
		}
		if err = ValidateUnresolvedIndexHints(ctx.GetContext(), queryPlan.GetQuery()); err != nil {
			return nil, err
		}
		return queryPlan, nil
	case *tree.ExplainAnalyze:
		return buildExplainAnalyze(ctx, stmt, isPrepareStmt, planningInput)
	case *tree.ExplainPhyPlan:
		return buildExplainPhyPlan(ctx, stmt, isPrepareStmt, planningInput)
	case *tree.Insert:
		return bindAndOptimizeInsertQuery(ctx, stmt, isPrepareStmt, false)
	case *tree.MultiInsert:
		return bindAndOptimizeMultiInsertQuery(ctx, stmt, isPrepareStmt)
	case *tree.Replace:
		if stmt.HasReturning() {
			return nil, moerr.NewNotSupported(ctx.GetContext(), "DML RETURNING does not support REPLACE")
		}
		return bindAndOptimizeReplaceQuery(ctx, stmt, isPrepareStmt, false)
	case *tree.Update:
		return bindAndOptimizeUpdateQuery(ctx, stmt, isPrepareStmt, false)
	case *tree.Delete:
		return bindAndOptimizeDeleteQuery(ctx, stmt, isPrepareStmt, false)
	case *tree.Merge:
		if stmt.HasReturning() {
			return nil, moerr.NewNotSupported(ctx.GetContext(), "DML RETURNING does not support MERGE")
		}
		return bindAndOptimizeMergeQuery(ctx, stmt, isPrepareStmt, false)
	case *tree.BeginTransaction:
		return buildBeginTransaction(stmt, ctx)
	case *tree.CommitTransaction:
		return buildCommitTransaction(stmt, ctx)
	case *tree.RollbackTransaction:
		return buildRollbackTransaction(stmt, ctx)
	case *tree.CreateDatabase:
		return buildCreateDatabase(stmt, ctx)
	case *tree.AlterDatabase:
		return buildAlterDatabase(stmt, ctx)
	case *tree.DropDatabase:
		return buildDropDatabase(stmt, ctx)
	case *tree.CreateTable:
		return buildCreateTable(ctx, stmt, nil, isPrepareStmt)
	case *tree.CreatePitr:
		return buildCreatePitr(stmt, ctx)
	case *tree.CreateCDC:
		return buildCreateCDC(stmt, ctx)
	case *tree.DropPitr:
		return buildDropPitr(stmt, ctx)
	case *tree.DropCDC:
		return buildDropCDC(stmt, ctx)
	case *tree.DropTable:
		return buildDropTable(stmt, ctx)
	case *tree.TruncateTable:
		return buildTruncateTable(stmt, ctx)
	case *tree.CreateSequence:
		return buildCreateSequence(stmt, ctx)
	case *tree.DropSequence:
		return buildDropSequence(stmt, ctx)
	case *tree.AlterSequence:
		return buildAlterSequence(stmt, ctx)
	case *tree.DropView:
		return buildDropView(stmt, ctx)
	case *tree.CreateView:
		return buildCreateView(stmt, ctx)
	case *tree.AlterView:
		return buildAlterView(stmt, ctx)
	case *tree.AlterTable:
		return buildAlterTable(stmt, ctx)
	case *tree.RenameTable:
		return buildRenameTable(stmt, ctx)
	case *tree.CreateIndex:
		return buildCreateIndex(stmt, ctx)
	case *tree.DropIndex:
		return buildDropIndex(stmt, ctx)
	case *tree.ShowCreateDatabase:
		return buildShowCreateDatabase(stmt, ctx)
	case *tree.ShowCreateTable:
		return buildShowCreateTable(stmt, ctx)
	case *tree.ShowCreateView:
		return buildShowCreateView(stmt, ctx)
	case *tree.ShowDatabases:
		return buildShowDatabases(stmt, ctx)
	case *tree.ShowTables:
		return buildShowTables(stmt, ctx)
	case *tree.CreatePropertyGraph:
		return buildCreatePropertyGraph(stmt, ctx)
	case *tree.DropPropertyGraph:
		return buildDropPropertyGraph(stmt, ctx)
	case *tree.ShowCreatePropertyGraph:
		return buildShowCreatePropertyGraph(stmt, nil, ctx)
	case *tree.ShowPropertyGraphs:
		return buildShowPropertyGraphs(stmt, ctx)
	case *tree.ShowSequences:
		return buildShowSequences(stmt, ctx)
	case *tree.ShowColumns:
		return buildShowColumns(stmt, ctx, isPrepareStmt)
	case *tree.ShowTableStatus:
		return buildShowTableStatus(stmt, ctx)
	case *tree.ShowTarget:
		return buildShowTarget(stmt, ctx)
	case *tree.ShowIndex:
		return buildShowIndex(stmt, ctx)
	case *tree.ShowIndexIgnored:
		return buildShowIndexIgnored(stmt, ctx)
	case *tree.ShowIndexStatus:
		return buildShowIndexStatus(stmt, ctx)
	case *tree.ShowGrants:
		return buildShowGrants(stmt, ctx)
	case *tree.ShowVariables:
		return buildShowVariables(stmt, ctx)
	case *tree.ShowCollation:
		return buildShowCollation(stmt, ctx)
	case *tree.ShowStatus:
		return buildShowStatus(stmt, ctx)
	case *tree.ShowProcessList:
		return buildShowProcessList(ctx)
	case *tree.ShowLocks:
		return buildShowLocks(stmt, ctx)
	case *tree.ShowNodeList:
		return buildShowNodeList(stmt, ctx)
	case *tree.ShowFunctionOrProcedureStatus:
		return buildShowFunctionOrProcedureStatus(stmt, ctx)
	case *tree.ShowTableNumber:
		return buildShowTableNumber(stmt, ctx)
	case *tree.ShowColumnNumber:
		return buildShowColumnNumber(stmt, ctx)
	case *tree.ShowTableValues:
		return buildShowTableValues(stmt, ctx)
	case *tree.ShowRolesStmt:
		return buildShowRoles(stmt, ctx)
	case *tree.SetVar:
		return buildSetVariables(stmt, ctx, isPrepareStmt)
	case *tree.Execute:
		return buildExecute(stmt, ctx)
	case *tree.Deallocate:
		return buildDeallocate(stmt, ctx)
	case *tree.Load:
		return bindAndOptimizeLoadQuery(ctx, stmt, isPrepareStmt, false)
	case *tree.PrepareStmt:
		return buildPrepare(stmt, ctx, planningInput)
	case *tree.PrepareString:
		return buildPrepare(stmt, ctx, nil)
	case *tree.CallStmt:
		if sqliceberg.IsBuiltinProcedure(stmt) {
			return buildIcebergBuiltinCall(stmt, ctx)
		}
		return nil, moerr.NewInternalErrorf(ctx.GetContext(), "statement: '%v'", tree.String(stmt, dialect.MYSQL))
	case *tree.Do, *tree.Declare:
		return nil, moerr.NewNotSupported(ctx.GetContext(), tree.String(stmt, dialect.MYSQL))
	case *tree.ExplainFor:
		return nil, moerr.NewNotSupported(ctx.GetContext(), "EXPLAIN FOR CONNECTION")
	case *tree.CreateExtension, *tree.LoadExtension:
		return nil, newUnsupportedExtensionError(ctx.GetContext())
	case *tree.ValuesStatement:
		return buildValues(stmt, ctx, isPrepareStmt)
	case *tree.LockTableStmt:
		return buildLockTables(stmt, ctx)
	case *tree.UnLockTableStmt:
		return buildUnLockTables(stmt, ctx)
	case *tree.ShowCreatePublications:
		return buildShowCreatePublications(stmt, ctx)
	case *tree.ShowPublicationCoverage:
		return buildShowPublicationCoverage(stmt, ctx)
	case *tree.ShowStages:
		return buildShowStages(stmt, ctx)
	case *tree.ShowSnapShots:
		return buildShowSnapShots(stmt, ctx)
	case *tree.CreateAccount:
		return buildCreateAccount(stmt, ctx, isPrepareStmt)
	case *tree.AlterAccount:
		return buildAlterAccount(stmt, ctx, isPrepareStmt)
	case *tree.DropAccount:
		return buildDropAccount(stmt, ctx, isPrepareStmt)
	case *tree.ShowAccountUpgrade:
		return buildShowAccountUpgrade(stmt, ctx)
	case *tree.ShowPitr:
		return buildShowPitr(stmt, ctx)
	case *tree.CloneTable:
		return buildCloneTable(stmt, ctx)
	default:
		return nil, moerr.NewInternalErrorf(ctx.GetContext(), "statement: '%v'", tree.String(stmt, dialect.MYSQL))
	}
}

// applySQLSelectLimit marks top-level SELECTs whose final result pipeline must
// enforce the session row cap. The compiler materializes ordinary finite caps
// only after optimization, avoiding changes to estimates and rewrites while
// still making the cap visible to offload serialization.
func applySQLSelectLimit(stmt *tree.Select, queryPlan *Plan) {
	query := queryPlan.GetQuery()
	if query != nil {
		query.ApplySqlSelectLimit = stmt != nil && !stmt.IsPerform &&
			!selectHasExplicitTopLevelLimit(stmt)
	}
}

func selectHasSQLCalcFoundRows(stmt *tree.Select) bool {
	for stmt != nil {
		switch body := stmt.Select.(type) {
		case *tree.SelectClause:
			return body.Option&tree.QuerySpecOptionSqlCalcFoundRows != 0
		case *tree.ParenSelect:
			stmt = body.Select
		case *tree.UnionClause:
			return selectStatementHasSQLCalcFoundRows(body.Left)
		default:
			return false
		}
	}
	return false
}

func selectStatementHasSQLCalcFoundRows(stmt tree.SelectStatement) bool {
	switch stmt := stmt.(type) {
	case *tree.Select:
		return selectHasSQLCalcFoundRows(stmt)
	case *tree.ParenSelect:
		return selectHasSQLCalcFoundRows(stmt.Select)
	default:
		return false
	}
}

// Parenthesized SELECTs are flattened by bindSelect. A LIMIT on any wrapper in
// that chain is the top-level explicit LIMIT and takes precedence over the
// session sql_select_limit value. Limits inside UNION arms and subqueries are
// deliberately not considered top-level limits.
func selectHasExplicitTopLevelLimit(stmt *tree.Select) bool {
	for stmt != nil {
		if stmt.Limit != nil && stmt.Limit.Count != nil {
			return true
		}
		paren, ok := stmt.Select.(*tree.ParenSelect)
		if !ok {
			return false
		}
		stmt = paren.Select
	}
	return false
}

// GetResultColumnsFromPlan
func GetResultColumnsFromPlan(p *Plan) []*ColDef {
	getResultColumnsByProjectionlist := func(query *Query) []*ColDef {
		step := int(query.MainOutputStep())
		if query.HasReturning {
			if query.ReturningStep < 0 || int(query.ReturningStep) >= len(query.Steps) {
				return nil
			}
			step = int(query.ReturningStep)
		}
		lastNode := query.Nodes[query.Steps[step]]
		if query.HasReturning && len(query.Headings) != len(lastNode.ProjectList) {
			return nil
		}
		columns := make([]*ColDef, len(lastNode.ProjectList))
		var integerValues []function.IntegerLogicalPrecision
		if query.IntegerPrecision != nil {
			integerValues = evaluateIntegerPrecision(query.IntegerPrecision)
		}

		// Only BOOLEAN wire metadata consumes expression kind. Keep all other
		// result types on the existing origin/key path.
		var kinds *resultColumnKinds
		publicationOutputs := query.QueryPublicationResultColumns
		for idx, expr := range lastNode.ProjectList {
			columns[idx] = &ColDef{
				Name: query.Headings[idx],
				Typ:  expr.Typ,
			}

			if idx < len(query.EnumSetResultTypes) && types.T(expr.Typ.Id).IsMySQLString() {
				source := &query.EnumSetResultTypes[idx]
				if isEnumOrSetPlanType(source) {
					columns[idx].EnumSetResultType = DeepCopyType(source)
				}
			}

			if graph := query.IntegerPrecision; graph != nil && idx < len(graph.Outputs) {
				out := graph.Outputs[idx]
				if out.Node != 0 && graph.Nodes[out.Node-1].Arithmetic {
					p := integerValues[out.Node-1]
					oid := types.T(expr.Typ.Id)
					if p.Known && (oid == types.T_int64 || oid == types.T_uint64) && p.Unsigned == oid.IsUnsignedInt() {
						columns[idx].IntegerResultPresentation = &plan.IntegerResultPresentation{DisplayLength: uint32(p.DisplayLength())}
					}
				}
			}
			if col := resultColumnDirectColRef(expr); col != nil {
				columns[idx].TblName = col.TblName
				columns[idx].DbName = col.DbName
			}

			var source *resultColumnSource
			if len(publicationOutputs) > 0 && publicationOutputs[0].Position == uint32(idx) {
				source = resultColumnSourceFromQueryPublication(query, publicationOutputs[0])
				publicationOutputs = publicationOutputs[1:]
			}
			if source == nil {
				source = findResultColumnSource(query, query.Steps[step], expr)
			}
			if expr.Typ.Id == int32(types.T_bool) {
				if source != nil {
					columns[idx].ResultColumnKind = plan.ResultColumnKind_RESULT_COLUMN_KIND_STORED
				} else {
					if kinds == nil {
						kinds = newResultColumnKinds(query)
					}
					columns[idx].ResultColumnKind = kinds.kind(query.Steps[step], expr)
				}
			}
			if source != nil {
				if source.queryPublication {
					columns[idx].TblName = source.tableName
					columns[idx].DbName = source.dbName
					columns[idx].Typ.AutoIncr = false
					columns[idx].Typ.Table = ""
				}
				if columns[idx].TblName == "" {
					columns[idx].TblName = source.tableName
				}
				if columns[idx].DbName == "" {
					columns[idx].DbName = source.dbName
				}
				columns[idx].OriginTblName = source.tableName
				columns[idx].OriginName = source.columnName
				columns[idx].Primary = source.primary
				columns[idx].Unique = source.unique
				columns[idx].MultipleKey = source.multipleKey
				columns[idx].NotNull = source.notNull
				if source.queryPublication || source.nullExtended {
					columns[idx].Typ.NotNullable = source.notNull
				} else {
					columns[idx].Typ.NotNullable = columns[idx].Typ.NotNullable || source.notNull
				}
				columns[idx].Typ.AutoIncr = columns[idx].Typ.AutoIncr || source.autoIncr
			}

		}

		return columns
	}

	switch logicPlan := p.Plan.(type) {
	case *plan.Plan_Query:
		switch logicPlan.Query.StmtType {
		case plan.Query_SELECT:
			return getResultColumnsByProjectionlist(logicPlan.Query)
		case plan.Query_INSERT, plan.Query_UPDATE, plan.Query_DELETE:
			if logicPlan.Query.HasReturning {
				return getResultColumnsByProjectionlist(logicPlan.Query)
			}
			return nil
		default:
			// insert/update/delete statement will return nil
			return nil
		}
	case *plan.Plan_Tcl:
		// begin/commmit/rollback statement will return nil
		return nil
	case *plan.Plan_Ddl:
		switch logicPlan.Ddl.DdlType {
		case plan.DataDefinition_SHOW_VARIABLES:
			typ := makeGeneratedPlan2Type(types.T_varchar, 1024, 0, false)
			return []*ColDef{
				{Typ: typ, Name: "Variable_name"},
				{Typ: typ, Name: "Value"},
			}
		case plan.DataDefinition_SHOW_COLLATION:
			// The frontend executes SHOW COLLATION without a query plan, but a
			// binary-protocol client reads COM_STMT_PREPARE metadata before any
			// EXECUTE: mirror doShowCollation's seven result columns, in order,
			// so the prepare response advertises the schema execution emits
			// instead of zero columns.
			showCollationStrType := makeGeneratedPlan2Type(types.T_varchar, 1024, 0, false)
			return []*ColDef{
				{Typ: showCollationStrType, Name: "Collation"},
				{Typ: showCollationStrType, Name: "Charset"},
				{Typ: makeGeneratedPlan2Type(types.T_int64, 21, 0, false), Name: "Id"},
				{Typ: showCollationStrType, Name: "Default"},
				{Typ: showCollationStrType, Name: "Compiled"},
				{Typ: makeGeneratedPlan2Type(types.T_int32, 11, 0, false), Name: "Sortlen"},
				{Typ: showCollationStrType, Name: "Pad_attribute"},
			}
		case plan.DataDefinition_CREATE_TABLE:
			return nil
		default:
			// show statement(except show variables) will return a query
			if logicPlan.Ddl.Query != nil {
				return getResultColumnsByProjectionlist(logicPlan.Ddl.Query)
			}
			return nil
		}
	}
	return nil
}

type resultColumnSource struct {
	dbName           string
	tableName        string
	columnName       string
	primary          bool
	unique           bool
	multipleKey      bool
	notNull          bool
	autoIncr         bool
	nullExtended     bool
	queryPublication bool
}

func resultColumnDirectColRef(expr *plan.Expr) *plan.ColRef {
	if expr == nil {
		return nil
	}
	if col := expr.GetCol(); col != nil {
		return col
	}
	if sourceExpr, ok := transparentOutputSourceExpr(expr); ok {
		return sourceExpr.GetCol()
	}
	return nil
}

// findResultColumnSource follows a result projection through transparent plan
// nodes and JOIN remappings until it reaches the table column that produced
// it. Expressions such as arithmetic, aggregation, and DISTINCT intentionally
// do not produce source metadata: marking those outputs as key columns would
// be less compatible than leaving the flags unset.
func findResultColumnSource(query *plan.Query, nodeID int32, expr *plan.Expr) *resultColumnSource {
	col := resultColumnDirectColRef(expr)
	if query == nil || col == nil {
		return nil
	}
	// The result expression belongs to the node's own projection list, so its
	// ColPos already carries that list's source identity. Local-slot semantics
	// are introduced only when a PROJECT passes an output reference into a
	// transparent child node.
	return findResultColumnSourceAtNode(query, nodeID, col, make(map[int32]bool), false)
}

func findResultColumnSourceAtNode(
	query *plan.Query,
	nodeID int32,
	ref *plan.ColRef,
	visited map[int32]bool,
	preferLocal bool,
) *resultColumnSource {
	if query == nil || ref == nil || nodeID < 0 || int(nodeID) >= len(query.Nodes) || visited[nodeID] {
		return nil
	}
	visited[nodeID] = true
	node := query.Nodes[nodeID]
	if node == nil {
		return nil
	}

	if node.GetQueryPublicationRef() != 0 {
		// Even a plan path that cannot identify a public projection slot must
		// not pass through to the publisher's physical key or relation fields.
		return nil
	}

	if node.NodeType == plan.Node_INDEX_SEARCH_SCAN {
		// INDEX_SEARCH_SCAN's TableDef describes the synthetic result schema
		// (pkid, score, and optional included columns), not the source table.
		// Resolve its output slots through the typed vector-index specification
		// so a pkid or included column carries the same metadata as a regular
		// table scan.  A score has no source column by design.
		vectorRef := ref
		if len(node.ProjectList) > 0 {
			// The vector scan projection can be deliberately reordered. Its
			// ColPos values are synthetic slots, so resolve by source identity
			// rather than treating the projection-list index as a local slot.
			sourceExpr := resultColumnProjectionByIdentity(node, ref)
			if sourceExpr != nil && sourceExpr.GetCol() != nil {
				vectorRef = sourceExpr.GetCol()
			}
		}
		return resultColumnSourceFromIndexSearchScan(node.IndexSearchScan, node.TableDef, vectorRef.ColPos)
	}

	if node.NodeType == plan.Node_TABLE_SCAN && node.LateGroupFetch {
		// The columns of a late group fetch stand for group outputs, which
		// have no source column (fetchGroupColumnsLate).
		return nil
	}

	if node.TableDef != nil && isResultColumnSourceNode(node.NodeType) {
		if len(node.ProjectList) > 0 {
			if sourceExpr := resultColumnProjectionByIdentity(node, ref); sourceExpr != nil {
				if sourceRef := sourceExpr.GetCol(); sourceRef != nil {
					return resultColumnSourceFromTableDef(node.TableDef, sourceRef.ColPos)
				}
			}
			return nil
		}
		if source := resultColumnSourceFromTableDef(node.TableDef, ref.ColPos); source != nil {
			return source
		}
	}

	if node.NodeType == plan.Node_SINK_SCAN {
		return findResultColumnSourceAtSinkScan(query, node, ref, visited, preferLocal)
	}

	if node.NodeType == plan.Node_VECTOR_QUERY_TOP {
		// The provider is control input. Result provenance belongs to the
		// preserved relational branch, not its one-column vector schema.
		if len(node.Children) != 3 {
			return nil
		}
		childRef := resultColumnJoinChildProjectionRef(query, node, 2, ref.ColPos)
		if childRef == nil {
			return nil
		}
		return findResultColumnSourceAtNode(query, node.Children[2], childRef, visited, false)
	}

	if node.NodeType == plan.Node_JOIN {
		return findResultColumnSourceAtJoin(query, node, ref, visited, preferLocal)
	}

	if !isResultColumnTransparentNode(node.NodeType) || len(node.Children) == 0 {
		return nil
	}

	projected := resultColumnProjectionAtNode(node, ref, preferLocal)
	if projected == nil {
		return nil
	}
	projectedRef := resultColumnDirectColRef(projected)
	if projectedRef == nil {
		return nil
	}

	var found *resultColumnSource
	for _, childID := range node.Children {
		candidate := findResultColumnSourceAtNode(query, childID, projectedRef, cloneVisitedResultColumnNodes(visited), resultColumnChildPrefersLocal(query, childID))
		if candidate == nil {
			continue
		}
		if found != nil && *found != *candidate {
			// The reference is ambiguous across children. Do not claim a key
			// flag when the plan no longer identifies one source column.
			return nil
		}
		found = candidate
	}
	return found
}

func resultColumnSourceFromQueryPublication(query *plan.Query, output plan.QueryPublicationResultColumn) *resultColumnSource {
	if output.Reference == 0 || uint64(output.Reference) > uint64(len(query.QueryPublicationReferences)) || output.Name == "" {
		return nil
	}
	reference := query.QueryPublicationReferences[output.Reference-1]
	if reference == nil {
		return nil
	}
	return &resultColumnSource{
		dbName: reference.SubscriptionName, tableName: reference.PublicationName,
		columnName: output.Name, notNull: output.NotNullable, queryPublication: true,
	}
}

// resultColumnChildPrefersLocal reports whether a reference a transparent
// node passes to this child names one of the child's output slots.
func resultColumnChildPrefersLocal(query *plan.Query, childID int32) bool {
	if childID < 0 || int(childID) >= len(query.Nodes) || query.Nodes[childID] == nil {
		return false
	}
	child := query.Nodes[childID]
	// 透明节点的列引用指向 JOIN 输出槽位，不是 JOIN 两侧的
	// 源列位置；左右两侧重排后这两种编号可能碰撞。
	return isResultColumnTransparentNode(child.NodeType) ||
		(child.NodeType == plan.Node_JOIN && len(child.BindingTags) == 0) ||
		child.NodeType == plan.Node_SINK_SCAN
}

// findResultColumnSourceAtSinkScan follows a reader of a materialized step to
// the step that computes the column. The reader emits the batches of the
// step's SINK, so the ColPos of its projection is a SINK output slot. A query
// that reads a shared result reports the metadata it reports when it computes
// the result in place.
func findResultColumnSourceAtSinkScan(
	query *plan.Query,
	node *plan.Node,
	ref *plan.ColRef,
	visited map[int32]bool,
	preferLocal bool,
) *resultColumnSource {
	if len(node.SourceStep) != 1 {
		return nil
	}
	var projected *plan.Expr
	if preferLocal && ref.RelPos == 0 && ref.ColPos >= 0 && int(ref.ColPos) < len(node.ProjectList) {
		projected = node.ProjectList[ref.ColPos]
	} else {
		projected = resultColumnProjectionByIdentity(node, ref)
	}
	slot := resultColumnDirectColRef(projected)
	step := node.SourceStep[0]
	if slot == nil || step < 0 || int(step) >= len(query.Steps) {
		return nil
	}
	sinkID := query.Steps[step]
	if sinkID < 0 || int(sinkID) >= len(query.Nodes) || visited[sinkID] {
		return nil
	}
	visited[sinkID] = true
	sink := query.Nodes[sinkID]
	if sink == nil || sink.NodeType != plan.Node_SINK || len(sink.Children) != 1 ||
		slot.ColPos < 0 || int(slot.ColPos) >= len(sink.ProjectList) {
		return nil
	}
	childRef := resultColumnDirectColRef(sink.ProjectList[slot.ColPos])
	if childRef == nil {
		return nil
	}
	childID := sink.Children[0]
	return findResultColumnSourceAtNode(query, childID, childRef, visited, resultColumnChildPrefersLocal(query, childID))
}

func findResultColumnSourceAtJoin(
	query *plan.Query,
	node *plan.Node,
	ref *plan.ColRef,
	visited map[int32]bool,
	preferLocal bool,
) *resultColumnSource {
	if query == nil || node == nil || ref == nil || len(node.Children) == 0 {
		return nil
	}

	route := resultColumnRouteAtJoin(query, node, ref, preferLocal)
	if route.computed || route.childExpr != nil && resultColumnDirectColRef(route.childExpr) == nil {
		return nil
	}
	projectedRef, childIdx := route.ref, route.childIdx
	if childIdx >= 0 && childIdx < len(node.Children) {
		candidate := findResultColumnSourceAtNode(
			query,
			node.Children[childIdx],
			projectedRef,
			cloneVisitedResultColumnNodes(visited),
			false,
		)
		return resultColumnSourceAfterJoin(candidate, node, childIdx)
	}

	// Plans from earlier optimization stages may not yet have the local JOIN
	// projection. Fall back to tracing each child by the source identity, but
	// reject an ambiguous match rather than assigning metadata from one side.
	var found *resultColumnSource
	foundChild := -1
	for childIdx, childID := range node.Children {
		candidate := findResultColumnSourceAtNode(
			query,
			childID,
			projectedRef,
			cloneVisitedResultColumnNodes(visited),
			false,
		)
		if candidate == nil {
			continue
		}
		if found != nil {
			return nil
		}
		found = candidate
		foundChild = childIdx
	}
	return resultColumnSourceAfterJoin(found, node, foundChild)
}

type resultColumnJoinRoute struct {
	projected *plan.Expr
	ref       *plan.ColRef
	childIdx  int
	childExpr *plan.Expr
	// computed belongs to the JOIN itself, rather than to a forwarded input.
	computed bool
}

// resultColumnRouteAtJoin owns the JOIN projection contract for origin/key,
// synthetic-score and computed-value provenance. A local JOIN output first
// resolves through ProjectList; its ColRef then identifies one child by RelPos
// and one output of that child by ColPos. Preserve the full child expression
// so value provenance can follow computations without restoring key metadata.
func resultColumnRouteAtJoin(query *plan.Query, node *plan.Node, ref *plan.ColRef, preferLocal bool) resultColumnJoinRoute {
	var projected *plan.Expr
	if node != nil && ref != nil {
		projected = resultColumnProjectionByIdentity(node, ref)
		if preferLocal && ref.RelPos == 0 && ref.ColPos >= 0 && int(ref.ColPos) < len(node.ProjectList) {
			projected = node.ProjectList[ref.ColPos]
		}
	}
	route := resultColumnRouteJoinProjection(query, node, projected, ref)
	if !route.computed && route.childIdx < 0 {
		route.childIdx = resultColumnJoinChildByBinding(query, node, route.ref)
	}
	return route
}

// A selected projection already owns its source reference. Share routing with
// origin lookup without reinterpreting that reference as another output slot.
func resultColumnRouteJoinProjection(query *plan.Query, node *plan.Node, projected *plan.Expr, ref *plan.ColRef) resultColumnJoinRoute {
	route := resultColumnJoinRoute{projected: projected, ref: ref, childIdx: -1}
	if query == nil || node == nil || ref == nil {
		return route
	}
	if route.projected != nil {
		route.ref = resultColumnDirectColRef(route.projected)
		if route.ref == nil {
			route.computed = true
			return route
		}
	}
	// insertMarkJoin owns one boolean marker at (bindingTag,0), remapped by
	// remapAllColRefs to (-1,0). It has no child source. Check the JOIN's own
	// reference before following a child: a forwarded AGG grouping slot may
	// also use (-1,0), but is still a stored value rather than this marker.
	if node.JoinType == plan.Node_MARK && route.ref.ColPos == 0 &&
		(route.ref.RelPos == -1 || slices.Contains(node.BindingTags, route.ref.RelPos)) {
		route.computed = true
		return route
	}
	if route.projected != nil {
		if col := route.ref; col.RelPos >= 0 && int(col.RelPos) < len(node.Children) {
			route.childIdx = int(col.RelPos)
			route.childExpr = resultColumnJoinChildProjection(query, node, route.childIdx, col.ColPos)
			if childRef := resultColumnDirectColRef(route.childExpr); childRef != nil {
				route.ref = childRef
			}
		}
	}
	return route
}

func resultColumnJoinChildProjectionRef(
	query *plan.Query,
	node *plan.Node,
	childIdx int,
	colPos int32,
) *plan.ColRef {
	return resultColumnDirectColRef(resultColumnJoinChildProjection(query, node, childIdx, colPos))
}

func resultColumnJoinChildProjection(
	query *plan.Query,
	node *plan.Node,
	childIdx int,
	colPos int32,
) *plan.Expr {
	if query == nil || node == nil || childIdx < 0 || childIdx >= len(node.Children) || colPos < 0 {
		return nil
	}
	childID := node.Children[childIdx]
	if childID < 0 || int(childID) >= len(query.Nodes) || query.Nodes[childID] == nil {
		return nil
	}
	child := query.Nodes[childID]
	if int(colPos) >= len(child.ProjectList) {
		return nil
	}
	return child.ProjectList[colPos]
}

func resultColumnJoinChildByBinding(query *plan.Query, node *plan.Node, ref *plan.ColRef) int {
	if query == nil || node == nil || ref == nil || len(node.Children) == 0 {
		return -1
	}
	childIdx := -1
	for i, childID := range node.Children {
		if !resultColumnNodeHasBindingTag(query, childID, ref.RelPos, make(map[int32]bool)) {
			continue
		}
		if childIdx >= 0 {
			return -1
		}
		childIdx = i
	}
	return childIdx
}

func resultColumnNodeHasBindingTag(query *plan.Query, nodeID, tag int32, visited map[int32]bool) bool {
	if query == nil || nodeID < 0 || int(nodeID) >= len(query.Nodes) || visited[nodeID] {
		return false
	}
	visited[nodeID] = true
	node := query.Nodes[nodeID]
	if node == nil {
		return false
	}
	for _, bindingTag := range node.BindingTags {
		if bindingTag == tag {
			return true
		}
	}
	for _, childID := range node.Children {
		if resultColumnNodeHasBindingTag(query, childID, tag, visited) {
			return true
		}
	}
	return false
}

func resultColumnSourceAfterJoin(source *resultColumnSource, node *plan.Node, childIdx int) *resultColumnSource {
	if source == nil || !nodeNullExtendsChild(node, childIdx) {
		return source
	}
	result := *source
	result.notNull = false
	result.nullExtended = true
	return &result
}

func cloneVisitedResultColumnNodes(visited map[int32]bool) map[int32]bool {
	clone := make(map[int32]bool, len(visited)+1)
	for nodeID, seen := range visited {
		clone[nodeID] = seen
	}
	return clone
}

func resultColumnProjectionAtNode(node *plan.Node, ref *plan.ColRef, preferLocal bool) *plan.Expr {
	if node == nil || ref == nil {
		return nil
	}
	if preferLocal && ref.RelPos == 0 && isResultColumnTransparentNode(node.NodeType) &&
		ref.ColPos >= 0 && int(ref.ColPos) < len(node.ProjectList) {
		// 从父节点传入的是这个节点的输出槽位；节点自己的投影表达式
		// 才使用子节点位置。包括中间 PROJECT，且计算列不能再按位置
		// 回退匹配到碰巧同号的真实表列。
		return node.ProjectList[ref.ColPos]
	}
	return resultColumnProjectionByIdentity(node, ref)
}

func resultColumnProjectionByIdentity(node *plan.Node, ref *plan.ColRef) *plan.Expr {
	if node == nil || ref == nil {
		return nil
	}
	// ColPos identifies the source column, not the position of the expression
	// in this node's projection.  A projection can reorder columns (for example
	// SELECT unique_value, id), so looking up ProjectList[ref.ColPos] can attach
	// the metadata of a different source column.  Resolve the source identity
	// across the whole projection first.
	for _, expr := range node.ProjectList {
		col := resultColumnDirectColRef(expr)
		if col == nil {
			continue
		}
		if resultColumnRefsHaveSamePosition(ref, col) {
			return expr
		}
	}

	// Some plan nodes omit relation/column positions while retaining names.
	// Use names only after the identity lookup, and require the names that are
	// available on both refs to agree so an ambiguous table-only match cannot
	// claim key metadata.
	for _, expr := range node.ProjectList {
		col := resultColumnDirectColRef(expr)
		if col == nil {
			continue
		}
		if resultColumnRefsMatchByName(ref, col) {
			return expr
		}
	}
	return nil
}

func resultColumnRefsHaveSamePosition(left, right *plan.ColRef) bool {
	if left == nil || right == nil {
		return false
	}
	return left.RelPos == right.RelPos && left.ColPos == right.ColPos
}

func resultColumnRefsMatchByName(left, right *plan.ColRef) bool {
	if left == nil || right == nil {
		return false
	}
	if left.Name != "" && right.Name != "" {
		if !strings.EqualFold(left.Name, right.Name) {
			return false
		}
		if left.TblName != "" && right.TblName != "" &&
			!strings.EqualFold(left.TblName, right.TblName) {
			return false
		}
		if left.DbName != "" && right.DbName != "" &&
			!strings.EqualFold(left.DbName, right.DbName) {
			return false
		}
		return true
	}
	if left.TblName == "" || right.TblName == "" ||
		!strings.EqualFold(left.TblName, right.TblName) {
		return false
	}
	if left.DbName != "" && right.DbName != "" &&
		!strings.EqualFold(left.DbName, right.DbName) {
		return false
	}
	return left.Name == "" && right.Name == ""
}

func isResultColumnSourceNode(nodeType plan.Node_NodeType) bool {
	switch nodeType {
	case plan.Node_TABLE_SCAN, plan.Node_EXTERNAL_SCAN, plan.Node_FUNCTION_SCAN:
		return true
	default:
		return false
	}
}

func isResultColumnTransparentNode(nodeType plan.Node_NodeType) bool {
	switch nodeType {
	case plan.Node_PROJECT,
		plan.Node_FILTER,
		plan.Node_SORT,
		plan.Node_SAMPLE,
		plan.Node_MATERIAL,
		plan.Node_PARTITION,
		plan.Node_GATHER:
		return true
	default:
		return false
	}
}

func resultColumnSourceFromTableDef(tableDef *plan.TableDef, colPos int32) *resultColumnSource {
	if tableDef == nil || colPos < 0 || int(colPos) >= len(tableDef.Cols) {
		return nil
	}
	col := tableDef.Cols[colPos]
	if col == nil {
		return nil
	}
	hasPrimary, primary := resultColumnUserPrimaryKey(tableDef, col.Name)
	var primaryIndex *plan.IndexDef
	if !hasPrimary {
		primaryIndex = resultColumnMetadataPrimaryIndex(tableDef)
		if primaryIndex != nil {
			primary = slices.ContainsFunc(primaryIndex.Parts, func(part string) bool {
				return resultColumnUserKeyPart(part) && strings.EqualFold(part, col.Name)
			})
		}
	}

	unique, multipleKey := false, false
	for _, index := range tableDef.Indexes {
		if index == nil || index == primaryIndex {
			continue
		}
		logicalParts := 0
		var firstPart string
		for _, part := range index.Parts {
			if !resultColumnUserKeyPart(part) {
				continue
			}
			if logicalParts == 0 {
				firstPart = part
			}
			logicalParts++
		}
		// Secondary key flags accumulate independently, including on columns
		// already marked as primary or unique by another index.
		if logicalParts > 0 && strings.EqualFold(firstPart, col.Name) {
			if index.Unique && logicalParts == 1 {
				unique = true
			} else {
				multipleKey = true
			}
		}
	}
	unique = unique || (col.Unique && !primary)
	tableName := tableDef.OriginalName
	if tableName == "" {
		tableName = tableDef.Name
	}
	return &resultColumnSource{
		dbName:      tableDef.DbName,
		tableName:   tableName,
		columnName:  col.GetOriginCaseName(),
		primary:     primary,
		unique:      unique,
		multipleKey: multipleKey,
		notNull:     primary || col.NotNull || col.Typ.NotNullable,
		autoIncr:    col.Typ.AutoIncr,
	}
}

func resultColumnNameInList(names []string, name string) bool {
	for _, candidate := range names {
		if strings.EqualFold(candidate, name) {
			return true
		}
	}
	return false
}

func resultColumnUserKeyPart(name string) bool {
	return name != "" && !catalog.IsAlias(name) &&
		!strings.EqualFold(name, catalog.FakePrimaryKeyColName) &&
		!strings.EqualFold(name, catalog.CPrimaryKeyColName)
}

// resultColumnUserPrimaryKey identifies the explicitly declared user PK,
// including the logical components of a hidden compound storage key.
func resultColumnUserPrimaryKey(tableDef *plan.TableDef, columnName string) (hasPrimary, primary bool) {
	if pkey := tableDef.Pkey; pkey != nil {
		parts := pkey.Names
		if len(parts) == 0 {
			parts = []string{pkey.PkeyColName}
		}
		for _, part := range parts {
			if resultColumnUserKeyPart(part) {
				hasPrimary = true
				primary = primary || strings.EqualFold(part, columnName)
			}
		}
	} else {
		// Older table definitions can carry primary-key metadata on columns.
		for _, col := range tableDef.Cols {
			if col != nil && col.Primary && resultColumnUserKeyPart(col.Name) {
				hasPrimary = true
				primary = primary || strings.EqualFold(col.Name, columnName)
			}
		}
	}
	return hasPrimary, primary
}

// This plan-only TableDef property identifies the first eligible unique
// index on a table without a user primary key. The scan's column pruning
// can discard other key parts, so its complete schema must be consulted
// before pruning. A property on the plan-owned copy survives plan cloning
// and serialization without changing physical PK or index metadata.
const resultMetadataPrimaryIndexProperty = "__mo_result_metadata_primary_index"

func retainResultColumnPrimaryIndexes(query *plan.Query) {
	for _, node := range query.Nodes {
		if node == nil || node.TableDef == nil || len(node.TableDef.Indexes) == 0 || !isResultColumnSourceNode(node.NodeType) {
			continue
		}
		tableDef := node.TableDef
		hasPrimary, _ := resultColumnUserPrimaryKey(tableDef, "")
		if hasPrimary {
			continue
		}
		index := resultColumnMetadataPrimaryIndex(tableDef)
		if index == nil || index.IndexName == "" {
			continue
		}
		cloned := CloneTableDefForPlan(tableDef, true)
		cloned.Props = append(slices.Clone(cloned.Props), &plan.PropertyDef{
			Key: resultMetadataPrimaryIndexProperty, Value: index.IndexName,
		})
		node.TableDef = cloned
	}
}

func resultColumnMetadataPrimaryIndex(tableDef *plan.TableDef) *plan.IndexDef {
	for _, prop := range tableDef.Props {
		if prop != nil && prop.Key == resultMetadataPrimaryIndexProperty {
			for _, index := range tableDef.Indexes {
				if index != nil && index.Unique && index.IndexName == prop.Value {
					return index
				}
			}
		}
	}
	for _, index := range tableDef.Indexes {
		if index == nil || !index.Unique {
			continue
		}
		prefixes, err := catalog.IndexPrefixLengthsFromParamsWithError(index.IndexAlgoParams)
		if err != nil {
			continue
		}
		hasFullKey := false
		for _, part := range index.Parts {
			if !resultColumnUserKeyPart(part) {
				continue
			}
			pos, found := resultColumnPositionByName(tableDef, part)
			if !found || !resultColumnMetadataPrimaryKeyPartEligible(tableDef.Cols[pos], prefixes[part]) {
				hasFullKey = false
				break
			}
			hasFullKey = true
		}
		if hasFullKey {
			return index
		}
	}
	return nil
}

func resultColumnMetadataPrimaryKeyPartEligible(col *plan.ColDef, prefixLength int) bool {
	if col.Hidden || !fkColumnNotNullable(col) ||
		(col.GeneratedCol != nil && !col.GeneratedCol.IsStored) {
		return false
	}
	if prefixLength <= 0 {
		return true
	}
	// DDL records character prefixes in characters and binary prefixes in
	// bytes, matching their declared Width, including RuneX storage of short
	// character strings and finite BLOB byte capacities.
	switch types.T(col.Typ.Id) {
	case types.T_char, types.T_varchar, types.T_binary, types.T_varbinary,
		types.T_rune1, types.T_rune2, types.T_rune3, types.T_rune4, types.T_blob:
		return col.Typ.Width > 0 && prefixLength >= int(col.Typ.Width)
	case types.T_text:
		// TEXT capacity is measured in bytes, while prefixes count characters.
		// Require an exact capacity match without multiplying the prefix length.
		definition, err := collation.EffectiveDefinition(col.Typ.Charset, col.Typ.CollationVersion)
		if err != nil {
			return false
		}
		maxBytes := int(definition.Charset.MaxBytes())
		return col.Typ.Width > 0 && maxBytes > 0 && int(col.Typ.Width)%maxBytes == 0 && prefixLength == int(col.Typ.Width)/maxBytes
	default:
		return false
	}
}
