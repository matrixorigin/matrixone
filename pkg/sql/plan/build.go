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
	"strings"
	"time"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	v2 "github.com/matrixorigin/matrixone/pkg/util/metric/v2"
)

func bindAndOptimizeSelectQuery(stmtType plan.Query_StatementType, ctx CompilerContext, stmt *tree.Select, isPrepareStmt bool, skipStats bool) (*Plan, error) {
	return buildSelectWithMetadata(stmtType, ctx, stmt, isPrepareStmt, skipStats, true, true, nil, nil, nil)
}

func bindAndOptimizeSelectQueryWithValidator(
	stmtType plan.Query_StatementType,
	ctx CompilerContext,
	stmt *tree.Select,
	isPrepareStmt bool,
	skipStats bool,
	allowZeroScalarRewrite bool,
	mode viewBindingMode,
	validate func(*QueryBuilder, *BindContext) error,
) (*Plan, error) {
	return buildSelectWithOptions(stmtType, ctx, stmt, isPrepareStmt, skipStats, allowZeroScalarRewrite, false, mode, validate, nil, nil)
}

func buildSelectWithMetadata(
	stmtType plan.Query_StatementType,
	ctx CompilerContext,
	stmt *tree.Select,
	isPrepareStmt, skipStats, allowZeroScalarRewrite, allowDeepNotExists bool,
	validate func(*QueryBuilder, *BindContext) error,
	published *publishedViewBuild,
	show *showMetadataRewrite,
) (*Plan, error) {
	return buildSelectWithOptions(stmtType, ctx, stmt, isPrepareStmt, skipStats, allowZeroScalarRewrite, allowDeepNotExists, viewBindingMode{}, validate, published, show)
}

func buildSelectWithOptions(
	stmtType plan.Query_StatementType,
	ctx CompilerContext,
	stmt *tree.Select,
	isPrepareStmt, skipStats, allowZeroScalarRewrite, allowDeepNotExists bool,
	mode viewBindingMode,
	validate func(*QueryBuilder, *BindContext) error,
	published *publishedViewBuild,
	show *showMetadataRewrite,
) (*Plan, error) {
	start := time.Now()
	defer func() {
		v2.TxnStatementBuildSelectHistogram.Observe(time.Since(start).Seconds())
	}()

	builder := NewQueryBuilder(stmtType, ctx, isPrepareStmt, true)
	builder.viewBindingMode = mode
	builder.publishedViews = published
	builder.showMetadata = show
	bindCtx := NewBindContext(builder, nil)
	bindCtx.allowDeepNotExists = allowDeepNotExists
	if allowZeroScalarRewrite {
		builder.zeroScalarRootCtx = bindCtx
	}
	if IsSnapshotValid(ctx.GetSnapshot()) {
		bindCtx.snapshot = ctx.GetSnapshot()
	}

	builder.collectSelectWarnings = stmtType == plan.Query_SELECT
	rootId, err := builder.bindSelect(stmt, bindCtx, true)
	if err != nil {
		return nil, err
	}
	builder.recordQueryPublicationResultColumns(rootId)
	protected := published != nil && len(published.requirements) != 0
	builder.skipStats = skipStats
	if !protected {
		builder.publishedViews = nil
		rootId = builder.reuseMultiReferenceCTEs(rootId)
		ctx.SetViews(bindCtx.views)
	}
	builder.qry.Steps = append(builder.qry.Steps, rootId)
	if validate != nil {
		if err = validate(builder, bindCtx); err != nil {
			return nil, err
		}
	}
	query, err := builder.createQuery()
	if err != nil {
		return nil, err
	}
	if protected {
		ctx.SetViews(bindCtx.views)
	}
	return &Plan{
		Plan: &plan.Plan_Query{
			Query: query,
		},
	}, err
}

func bindAndOptimizeInsertQuery(ctx CompilerContext, stmt *tree.Insert, isPrepareStmt bool, skipStats bool) (*Plan, error) {
	start := time.Now()
	defer func() {
		v2.TxnStatementBuildInsertHistogram.Observe(time.Since(start).Seconds())
	}()

	snapshot := validSnapshotOf(ctx)
	rewrittenStmt, viewCtx, err := rewriteInsertForUpdatableView(ctx, stmt, snapshot)
	if err != nil {
		if !stmt.HasReturning() && moerr.IsMoErrCode(err, moerr.ErrUnsupportedDML) &&
			len(stmt.OnDuplicateUpdate) == 0 {
			return buildInsertWithViewCtx(stmt, ctx, isPrepareStmt, nil)
		}
		return nil, err
	}
	stmt = rewrittenStmt

	builder := NewQueryBuilder(plan.Query_INSERT, ctx, isPrepareStmt, true)
	builder.viewDMLCtx = viewCtx
	builder.parseOptimizeHints()
	bindCtx := NewBindContext(builder, nil)
	bindCtx.snapshot = snapshot
	if err := validateReturningSyntax(builder, stmt); err != nil {
		return nil, err
	}
	builder.returningRequested = stmt.HasReturning()

	if !stmt.Overwrite && len(stmt.PartitionNames) != 0 {
		return nil, moerr.NewNotSupported(ctx.GetContext(), "INSERT with explicit PARTITION selection")
	}
	rootId, err := builder.bindInsert(stmt, bindCtx)
	if err != nil {
		if stmt.HasReturning() {
			if feature := returningFallbackFeature(err, "legacy INSERT path"); feature != "" {
				return nil, returningNotSupported(builder, feature)
			}
		}
		// ON DUPLICATE KEY UPDATE is handled by the modern path. Plain INSERT
		// into an unsupported target can still use the existing fallback.
		if !stmt.HasReturning() && moerr.IsMoErrCode(err, moerr.ErrUnsupportedDML) &&
			len(stmt.OnDuplicateUpdate) == 0 {
			return buildInsertWithViewCtx(stmt, ctx, isPrepareStmt, viewCtx)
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
	applyViewDMLPlanMetadata(ctx, bindCtx, query, viewCtx, isPrepareStmt)

	// Enforce foreign key constraints for the modern insert path. The child→parent
	// parent-existence check is row-scoped and in-plan for every conflict action:
	// plain INSERT / ON DUPLICATE KEY UPDATE assert over the materialized image (see
	// modernInsertFkCheckEnabled / appendForeignConstrantPlan), and INSERT IGNORE
	// drops the offending rows (see buildInsertIgnoreFkFilter). Only self-referencing
	// FKs still need a post-execution DetectSql, generated here for all of them.
	tblInfo, err := getDmlTableInfo(ctx, tree.TableExprs{stmt.Table}, stmt.With, nil, "insert")
	if err != nil {
		return nil, err
	}
	if len(tblInfo.tableDefs) == 1 && len(tblInfo.tableDefs[0].Fkeys) > 0 {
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
	start := time.Now()
	defer func() {
		v2.TxnStatementBuildInsertHistogram.Observe(time.Since(start).Seconds())
	}()

	snapshot := validSnapshotOf(ctx)
	rewrittenStmt, viewCtx, err := rewriteReplaceForUpdatableView(ctx, stmt, snapshot)
	if err != nil {
		return nil, err
	}
	stmt = rewrittenStmt

	builder := NewQueryBuilder(plan.Query_INSERT, ctx, isPrepareStmt, true)
	builder.viewDMLCtx = viewCtx
	builder.parseOptimizeHints()
	bindCtx := NewBindContext(builder, nil)
	bindCtx.snapshot = snapshot

	if len(stmt.PartitionNames) != 0 {
		return nil, moerr.NewNotSupported(ctx.GetContext(), "REPLACE with explicit PARTITION selection")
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
	applyViewDMLPlanMetadata(ctx, bindCtx, query, viewCtx, isPrepareStmt)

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

	builder := NewQueryBuilder(plan.Query_INSERT, ctx, isPrepareStmt, true)
	bindCtx := NewBindContext(builder, nil)
	if IsSnapshotValid(ctx.GetSnapshot()) {
		bindCtx.snapshot = ctx.GetSnapshot()
	}

	rootId, err := builder.bindLoad(stmt, bindCtx)
	if err != nil {
		if moerr.IsMoErrCode(err, moerr.ErrUnsupportedDML) {
			return buildLoad(stmt, ctx, isPrepareStmt)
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

	snapshot := validSnapshotOf(ctx)
	rewrittenStmt, viewCtx, err := rewriteDeleteForUpdatableView(ctx, stmt, snapshot)
	if err != nil {
		if !stmt.HasReturning() && moerr.IsMoErrCode(err, moerr.ErrUnsupportedDML) {
			return buildDeleteWithViewCtx(stmt, ctx, isPrepareStmt, nil)
		}
		return nil, err
	}
	stmt = rewrittenStmt

	builder := NewQueryBuilder(plan.Query_DELETE, ctx, isPrepareStmt, true)
	builder.viewDMLCtx = viewCtx
	builder.roleRuleRowLocalWrite = stmt.RewriteOption != nil && len(stmt.RewriteOption.RoleRules) != 0
	bindCtx := NewBindContext(builder, nil)
	bindCtx.snapshot = snapshot
	if err := validateReturningSyntax(builder, stmt); err != nil {
		return nil, err
	}
	builder.returningRequested = stmt.HasReturning()

	if len(stmt.PartitionNames) != 0 {
		return nil, moerr.NewNotSupported(ctx.GetContext(), "DELETE with explicit PARTITION selection")
	}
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
			return buildDeleteWithViewCtx(stmt, ctx, isPrepareStmt, viewCtx)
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
	applyViewDMLPlanMetadata(ctx, bindCtx, query, viewCtx, isPrepareStmt)
	return &Plan{
		Plan: &plan.Plan_Query{
			Query: query,
		},
	}, err
}

func bindAndOptimizeUpdateQuery(ctx CompilerContext, stmt *tree.Update, isPrepareStmt bool, skipStats bool) (*Plan, error) {
	start := time.Now()
	defer func() {
		v2.TxnStatementBuildDeleteHistogram.Observe(time.Since(start).Seconds())
	}()
	if err := validateMultiTableUpdateClauses(ctx, stmt); err != nil {
		return nil, err
	}

	snapshot := validSnapshotOf(ctx)
	rewrittenStmt, viewCtx, err := rewriteUpdateForUpdatableView(ctx, stmt, snapshot)
	if err != nil {
		if !stmt.HasReturning() && moerr.IsMoErrCode(err, moerr.ErrUnsupportedDML) {
			return buildTableUpdateWithViewCtx(stmt, ctx, isPrepareStmt, nil)
		}
		return nil, err
	}
	stmt = rewrittenStmt

	builder := NewQueryBuilder(plan.Query_UPDATE, ctx, isPrepareStmt, true)
	builder.viewDMLCtx = viewCtx
	builder.roleRuleRowLocalWrite = stmt.RewriteOption != nil && len(stmt.RewriteOption.RoleRules) != 0
	bindCtx := NewBindContext(builder, nil)
	bindCtx.snapshot = snapshot
	if err := validateReturningSyntax(builder, stmt); err != nil {
		return nil, err
	}
	builder.returningRequested = stmt.HasReturning()

	rootId, err := builder.bindUpdate(stmt, bindCtx)
	if err != nil {
		route, reason, routedErr := classifyUpdatePlannerError(err)
		switch route {
		case updatePlannerLegacy:
			recordUpdatePlannerRoute(route, reason, "selected")
			if stmt.HasReturning() {
				if reason == updateRouteReasonExternalTable {
					return nil, returningNotSupported(builder, "external table")
				}
				return nil, returningNotSupported(builder, "legacy UPDATE path")
			}
			return buildTableUpdateWithViewCtx(stmt, ctx, isPrepareStmt, viewCtx)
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
	applyViewDMLPlanMetadata(ctx, bindCtx, query, viewCtx, isPrepareStmt)

	enabled, err := IsForeignKeyChecksEnabled(ctx)
	if err != nil {
		return nil, err
	}
	if enabled && query.HasForeignKeyAction {
		tblInfo, resolveErr := getUpdateTableInfo(ctx, stmt)
		if resolveErr != nil {
			return nil, resolveErr
		}
		for i, tableDef := range tblInfo.tableDefs {
			if len(tblInfo.updateKeys[i]) == 0 {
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
				tblInfo.objRef[i].SchemaName,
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

func buildExplainPlan(ctx CompilerContext, stmt tree.Statement, isPrepareStmt bool) (*Plan, error) {
	start := time.Now()
	defer func() {
		v2.TxnStatementBuildExplainHistogram.Observe(time.Since(start).Seconds())
	}()

	//get query optimizer and execute Optimize
	plan, err := BuildPlan(ctx, stmt, isPrepareStmt)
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
	if plan.GetQuery() == nil {
		return nil, moerr.NewNotSupported(ctx.GetContext(), "the sql query plan does not support explain.")
	}
	if len(plan.GetQuery().GetQueryPublicationReferences()) != 0 {
		return nil, moerr.NewNotSupported(ctx.GetContext(), "EXPLAIN for a query publication")
	}

	return plan, nil
}

func buildExplainAnalyze(ctx CompilerContext, stmt *tree.ExplainAnalyze, isPrepareStmt bool) (*Plan, error) {
	if err := validateExplainOptions(ctx.GetContext(), stmt.Options, "ANALYZE"); err != nil {
		return nil, err
	}
	return buildExplainPlan(ctx, stmt.Statement, isPrepareStmt)
}

func buildExplainPhyPlan(ctx CompilerContext, stmt *tree.ExplainPhyPlan, isPrepareStmt bool) (*Plan, error) {
	if err := validateExplainOptions(ctx.GetContext(), stmt.Options, "PHYPLAN"); err != nil {
		return nil, err
	}
	return buildExplainPlan(ctx, stmt.Statement, isPrepareStmt)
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

func BuildPlan(ctx CompilerContext, stmt tree.Statement, isPrepareStmt bool) (*Plan, error) {
	start := time.Now()
	defer func() {
		v2.TxnStatementBuildPlanHistogram.Observe(time.Since(start).Seconds())
	}()
	_, task := gotrace.NewTask(context.TODO(), "plan.BuildPlan")
	defer task.End()
	switch stmt := stmt.(type) {
	case *tree.Select:
		if stmt.IsPerform && selectHasExportParam(stmt) {
			return nil, moerr.NewNotSupported(ctx.GetContext(), "PERFORM SELECT INTO OUTFILE")
		}
		return bindAndOptimizeSelectQuery(plan.Query_SELECT, ctx, stmt, isPrepareStmt, false)
	case *tree.ParenSelect:
		return bindAndOptimizeSelectQuery(plan.Query_SELECT, ctx, stmt.Select, isPrepareStmt, false)
	case *tree.ExplainStmt:
		if err := validateExplainOptions(ctx.GetContext(), stmt.Options, ""); err != nil {
			return nil, err
		}
		return buildExplainPlan(ctx, stmt.Statement, isPrepareStmt)
	case *tree.ExplainAnalyze:
		return buildExplainAnalyze(ctx, stmt, isPrepareStmt)
	case *tree.ExplainPhyPlan:
		return buildExplainPhyPlan(ctx, stmt, isPrepareStmt)
	case *tree.Insert:
		return bindAndOptimizeInsertQuery(ctx, stmt, isPrepareStmt, false)
	case *tree.Replace:
		if stmt.HasReturning() {
			return nil, moerr.NewNotSupported(ctx.GetContext(), "DML RETURNING does not support REPLACE")
		}
		return bindAndOptimizeReplaceQuery(ctx, stmt, isPrepareStmt, false)
	case *tree.Update:
		if err := checkRoleRuleWriteTarget(ctx, stmt.Tables, stmt.RewriteOption); err != nil {
			return nil, err
		}
		return bindAndOptimizeUpdateQuery(ctx, stmt, isPrepareStmt, false)
	case *tree.Delete:
		if err := checkRoleRuleWriteTarget(ctx, stmt.Tables, stmt.RewriteOption); err != nil {
			return nil, err
		}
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
	case *tree.ShowSequences:
		return buildShowSequences(stmt, ctx)
	case *tree.ShowColumns:
		return buildShowColumns(stmt, ctx)
	case *tree.ShowTableStatus:
		return buildShowTableStatus(stmt, ctx)
	case *tree.ShowCollation:
		return buildShowCollation(stmt, ctx)
	case *tree.ShowTarget:
		return buildShowTarget(stmt, ctx)
	case *tree.ShowIndex:
		return buildShowIndex(stmt, ctx)
	case *tree.ShowGrants:
		return buildShowGrants(stmt, ctx)
	case *tree.ShowVariables:
		return buildShowVariables(stmt, ctx)
	case *tree.ShowStatus:
		return buildShowStatus(stmt, ctx)
	case *tree.ShowProcessList:
		return buildShowProcessList(stmt, ctx)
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
	case *tree.PrepareStmt, *tree.PrepareString:
		return buildPrepare(stmt, ctx)
	case *tree.CallStmt:
		if isIcebergBuiltinCall(stmt) {
			return buildIcebergBuiltinCall(stmt, ctx)
		}
		return nil, moerr.NewInternalErrorf(ctx.GetContext(), "statement: '%v'", tree.String(stmt, dialect.MYSQL))
	case *tree.Do, *tree.Declare:
		return nil, moerr.NewNotSupported(ctx.GetContext(), tree.String(stmt, dialect.MYSQL))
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

// GetResultColumnsFromPlan
func GetResultColumnsFromPlan(p *Plan) []*ColDef {
	getResultColumnsByProjectionlist := func(query *Query, includeSourceFlags bool) []*ColDef {
		if len(query.Steps) == 0 {
			return nil
		}
		step := len(query.Steps) - 1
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
		for idx, expr := range lastNode.ProjectList {
			columns[idx] = &ColDef{
				Name: query.Headings[idx],
				Typ:  expr.Typ,
			}

			if exprCol, ok := expr.Expr.(*plan.Expr_Col); ok {
				if col := exprCol.Col; col != nil {
					columns[idx].TblName = col.TblName
					columns[idx].DbName = col.DbName
				}
			}

			if includeSourceFlags {
				if source := findResultColumnSource(query, query.Steps[step], expr); source != nil {
					columns[idx].Primary = source.primary
					columns[idx].Unique = source.unique
					columns[idx].NotNull = source.notNull
					if source.nullExtended {
						columns[idx].Typ.NotNullable = false
					} else {
						columns[idx].Typ.NotNullable = columns[idx].Typ.NotNullable || source.notNull
					}
					columns[idx].Typ.AutoIncr = !source.publication && (columns[idx].Typ.AutoIncr || source.autoIncr)
				}
			}
		}
		for _, result := range query.QueryPublicationResultColumns {
			if result == nil || int(result.Position) >= len(columns) ||
				result.Reference == 0 || int(result.Reference) > len(query.QueryPublicationReferences) {
				continue
			}
			column := columns[result.Position]
			ref := query.QueryPublicationReferences[result.Reference-1]
			column.DbName, column.TblName, column.OriginName = ref.SubscriptionName, ref.PublicationName, result.Name
			column.Primary, column.Unique, column.NotNull = false, false, false
			column.Typ.AutoIncr = false
			column.Typ.Table = ""
			column.QueryPublicationMetadata = result.Metadata
		}

		return columns
	}

	switch logicPlan := p.Plan.(type) {
	case *plan.Plan_Query:
		switch logicPlan.Query.StmtType {
		case plan.Query_SELECT:
			return getResultColumnsByProjectionlist(logicPlan.Query, true)
		case plan.Query_INSERT, plan.Query_UPDATE, plan.Query_DELETE:
			if logicPlan.Query.HasReturning {
				return getResultColumnsByProjectionlist(logicPlan.Query, true)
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
			typ := plan.Type{
				Id:    int32(types.T_varchar),
				Width: 1024,
			}
			return []*ColDef{
				{Typ: typ, Name: "Variable_name"},
				{Typ: typ, Name: "Value"},
			}
		case plan.DataDefinition_CREATE_TABLE:
			return nil
		default:
			// show statement(except show variables) will return a query
			if logicPlan.Ddl.Query != nil {
				return getResultColumnsByProjectionlist(logicPlan.Ddl.Query, false)
			}
			return nil
		}
	}
	return nil
}

type resultColumnSource struct {
	publication  bool
	primary      bool
	unique       bool
	notNull      bool
	autoIncr     bool
	nullExtended bool
}

// findResultColumnSource follows a result projection through transparent plan
// nodes and JOIN remappings until it reaches the table column that produced
// it. Expressions such as arithmetic, aggregation, and DISTINCT intentionally
// do not produce source metadata: marking those outputs as key columns would
// be less compatible than leaving the flags unset.
func findResultColumnSource(query *plan.Query, nodeID int32, expr *plan.Expr) *resultColumnSource {
	return findResultColumnSourceFromNodeExpr(query, nodeID, expr, make(map[int32]bool))
}

func findResultColumnSourceFromNodeExpr(
	query *plan.Query,
	nodeID int32,
	expr *plan.Expr,
	visited map[int32]bool,
) *resultColumnSource {
	if raw := mysqlSpecialDisplayColumn(expr); raw != nil {
		expr = raw
	}
	if query == nil || expr == nil || expr.GetCol() == nil || nodeID < 0 || int(nodeID) >= len(query.Nodes) || visited[nodeID] {
		return nil
	}
	visited[nodeID] = true
	node := query.Nodes[nodeID]
	if node == nil {
		return nil
	}
	// A publication is a logical relation. Keep a source for outer-join
	// nullability without following it to the publisher's physical columns.
	if node.QueryPublicationRef != 0 || node.QueryPublicationBarrier {
		return &resultColumnSource{publication: true}
	}
	ref := expr.GetCol()

	if node.TableDef != nil && isResultColumnSourceNode(node.NodeType) {
		return resultColumnSourceFromTableDef(node.TableDef, ref.ColPos)
	}

	if ref.RelPos < 0 {
		return nil
	}

	if node.NodeType == plan.Node_JOIN {
		return findResultColumnSourceFromJoinExpr(query, node, ref, visited)
	}

	if !isResultColumnTransparentNode(node.NodeType) || len(node.Children) == 0 {
		return nil
	}

	if len(node.Children) == 1 {
		return findResultColumnSourceFromOutputSlot(
			query,
			node.Children[0],
			ref,
			ref.RelPos == 0,
			visited,
		)
	}

	var found *resultColumnSource
	for _, childID := range node.Children {
		candidate := findResultColumnSourceFromOutputSlot(
			query,
			childID,
			ref,
			false,
			cloneVisitedResultColumnNodes(visited),
		)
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

func findResultColumnSourceFromOutputSlot(
	query *plan.Query,
	nodeID int32,
	ref *plan.ColRef,
	preferLocal bool,
	visited map[int32]bool,
) *resultColumnSource {
	if query == nil || ref == nil || nodeID < 0 || int(nodeID) >= len(query.Nodes) || visited[nodeID] {
		return nil
	}
	node := query.Nodes[nodeID]
	if node == nil {
		return nil
	}

	if len(node.ProjectList) > 0 {
		if preferLocal {
			if ref.ColPos < 0 || int(ref.ColPos) >= len(node.ProjectList) {
				return nil
			}
			return findResultColumnSourceFromNodeExpr(query, nodeID, node.ProjectList[ref.ColPos], visited)
		}
		projected := resultColumnProjectionAtNode(node, ref)
		if projected == nil {
			return nil
		}
		return findResultColumnSourceFromNodeExpr(query, nodeID, projected, visited)
	}

	visited[nodeID] = true
	if node.QueryPublicationRef != 0 || node.QueryPublicationBarrier {
		if !preferLocal && !resultColumnNodeHasBindingTag(query, nodeID, ref.RelPos, make(map[int32]bool)) {
			return nil
		}
		return &resultColumnSource{publication: true}
	}
	if node.TableDef != nil && isResultColumnSourceNode(node.NodeType) {
		return resultColumnSourceFromTableDef(node.TableDef, ref.ColPos)
	}
	if ref.RelPos < 0 {
		return nil
	}
	if node.NodeType == plan.Node_JOIN {
		return findResultColumnSourceFromJoinExpr(query, node, ref, visited)
	}
	if !isResultColumnTransparentNode(node.NodeType) || len(node.Children) == 0 {
		return nil
	}
	if len(node.Children) == 1 {
		return findResultColumnSourceFromOutputSlot(query, node.Children[0], ref, preferLocal, visited)
	}

	var found *resultColumnSource
	for _, childID := range node.Children {
		candidate := findResultColumnSourceFromOutputSlot(
			query,
			childID,
			ref,
			false,
			cloneVisitedResultColumnNodes(visited),
		)
		if candidate == nil {
			continue
		}
		if found != nil && *found != *candidate {
			return nil
		}
		found = candidate
	}
	return found
}

func findResultColumnSourceFromJoinExpr(
	query *plan.Query,
	node *plan.Node,
	ref *plan.ColRef,
	visited map[int32]bool,
) *resultColumnSource {
	if query == nil || node == nil || ref == nil || len(node.Children) == 0 {
		return nil
	}

	if joinRefUsesLocalChildPos(query, node, ref) {
		childIdx := int(ref.RelPos)
		candidate := findResultColumnSourceFromOutputSlot(
			query,
			node.Children[childIdx],
			ref,
			true,
			cloneVisitedResultColumnNodes(visited),
		)
		return resultColumnSourceAfterJoin(candidate, node, childIdx)
	}

	if childIdx := resultColumnJoinChildByBinding(query, node, ref); childIdx >= 0 && childIdx < len(node.Children) {
		candidate := findResultColumnSourceFromOutputSlot(
			query,
			node.Children[childIdx],
			ref,
			false,
			cloneVisitedResultColumnNodes(visited),
		)
		return resultColumnSourceAfterJoin(candidate, node, childIdx)
	}

	// Plans from earlier optimization stages may not yet have local JOIN
	// projections or binding tags. Fall back to tracing each child by source
	// identity, rejecting ambiguous matches.
	var found *resultColumnSource
	foundChild := -1
	for childIdx, childID := range node.Children {
		candidate := findResultColumnSourceFromOutputSlot(
			query,
			childID,
			ref,
			false,
			cloneVisitedResultColumnNodes(visited),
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

func joinRefUsesLocalChildPos(query *plan.Query, node *plan.Node, ref *plan.ColRef) bool {
	if query == nil || node == nil || ref == nil || ref.RelPos < 0 || int(ref.RelPos) >= len(node.Children) {
		return false
	}
	childID := node.Children[ref.RelPos]
	if childID < 0 || int(childID) >= len(query.Nodes) || query.Nodes[childID] == nil {
		return false
	}
	child := query.Nodes[childID]
	if len(child.ProjectList) > 0 && ref.ColPos >= 0 && int(ref.ColPos) < len(child.ProjectList) &&
		nodeProjectListIsLocallyRemapped(child) {
		return true
	}
	return resultColumnJoinChildByBinding(query, node, ref) < 0 && len(child.ProjectList) > 0
}

func nodeProjectListIsLocallyRemapped(node *plan.Node) bool {
	if node == nil || len(node.ProjectList) == 0 {
		return false
	}
	maxLocalRelPos := int32(0)
	if node.NodeType == plan.Node_JOIN {
		maxLocalRelPos = 1
	}
	for _, expr := range node.ProjectList {
		col := expr.GetCol()
		if col == nil {
			continue
		}
		if col.RelPos > maxLocalRelPos {
			return false
		}
	}
	return true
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

func resultColumnProjectionAtNode(node *plan.Node, ref *plan.ColRef) *plan.Expr {
	if node == nil || ref == nil {
		return nil
	}
	// ColPos identifies the source column, not the position of the expression
	// in this node's projection.  A projection can reorder columns (for example
	// SELECT unique_value, id), so looking up ProjectList[ref.ColPos] can attach
	// the metadata of a different source column.  Resolve the source identity
	// across the whole projection first.
	for _, expr := range node.ProjectList {
		col := expr.GetCol()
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
		col := expr.GetCol()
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
	if tableDef == nil || strings.HasPrefix(tableDef.Name, catalog.IndexTableNamePrefix) ||
		colPos < 0 || int(colPos) >= len(tableDef.Cols) {
		return nil
	}
	col := tableDef.Cols[colPos]
	if col == nil || col.Hidden {
		return nil
	}
	primary := col.Primary
	if !primary && tableDef.Pkey != nil {
		primary = resultColumnNameInList(tableDef.Pkey.Names, col.Name)
	}
	unique := col.Unique && !primary
	if !primary && !unique {
		for _, index := range tableDef.Indexes {
			if index == nil || !index.Unique || len(index.Parts) != 1 {
				continue
			}
			if resultColumnNameInList(index.Parts, col.Name) {
				unique = true
				break
			}
		}
	}
	notNull := primary || col.NotNull || col.Typ.NotNullable || (col.Default != nil && !col.Default.NullAbility)
	return &resultColumnSource{
		primary:  primary,
		unique:   unique,
		notNull:  notNull,
		autoIncr: col.Typ.AutoIncr,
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
