// Copyright 2026 Matrix Origin
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package plan

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"strings"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/catalog/mvdefinition"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/features"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect/mysql"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function"
)

// Background refresh uses an internal compiler context without the defining
// session's sql_mode. Check that the definition binds under those rules before
// publishing a job that might otherwise remain uninitialized.
type materializedViewRefreshCompilerContext struct{ CompilerContext }

func (c materializedViewRefreshCompilerContext) ResolveVariable(name string, system, global bool) (any, error) {
	if system && !global && strings.EqualFold(name, "sql_mode") {
		return nil, nil
	}
	return c.CompilerContext.ResolveVariable(name, system, global)
}

// Direct FROM sources are the complete scheduling and snapshot boundary.
// Nested queries and session inputs cannot participate until their dependencies
// are represented too. Inspect the AST before binding can fold volatile inputs.
func validateMaterializedViewQuery(ctx context.Context, stmt *tree.Select) error {
	unsupported := func() error {
		return moerr.NewNotSupported(ctx, "materialized view requires deterministic expressions without subqueries, CTEs or session variables")
	}
	if stmt == nil || stmt.With != nil {
		return unsupported()
	}
	var err error
	walkASTExpressions(stmt, func(expr tree.Expr) bool {
		if err != nil {
			return false
		}
		switch node := expr.(type) {
		case *tree.Subquery, *tree.VarExpr, *tree.ParamExpr:
			err = unsupported()
		case *tree.CastExpr:
			// The AST does not retain the source column type here. A cast from
			// TIMESTAMP to DATE/DATETIME/string can therefore be timezone
			// sensitive while looking identical to a numeric cast. Refresh
			// workers do not inherit the defining session's timezone.
			err = unsupported()
		case *tree.IntervalExpr:
			// TIMESTAMP +/- INTERVAL uses the session timezone for calendar
			// arithmetic and must not run in a differently configured worker.
			err = unsupported()
		case *tree.FuncExpr:
			name := materializedViewIncrementalFunctionName(node)
			if materializedViewSessionDependentFunction(name) || materializedViewTimezoneSensitiveFunction(name) || function.GetFunctionIsVolatileOrRealTimeRelatedByName(name) {
				err = unsupported()
			}
		}
		return err == nil
	})
	return err
}

func materializedViewSessionDependentFunction(name string) bool {
	switch name {
	case "database", "schema", "user", "system_user", "session_user", "current_user",
		"current_account_id", "current_account_name", "current_role", "current_role_id",
		"current_role_name", "current_user_id", "current_user_name":
		return true
	default:
		return false
	}
}

func materializedViewTimezoneSensitiveFunction(name string) bool {
	switch name {
	case "date_trunc", "date_format", "to_date", "str_to_date",
		"unix_timestamp", "from_unixtime", "timestampadd", "timestampdiff",
		"date_add", "date_sub", "adddate", "subdate", "addtime", "subtime",
		"extract", "date", "year", "yearweek", "quarter", "month", "week",
		"day", "dayofmonth", "dayofweek", "dayofyear", "hour", "minute",
		"second", "microsecond", "time", "ts_to_time", "convert_tz",
		"weekday", "weekofyear", "dayname", "monthname", "last_day", "interval":
		return true
	default:
		return false
	}
}

// materializedViewExpressionRule checks executable expressions after binding.
// This sees wildcard expansion and implicit join expressions. AST names alone
// cannot distinguish same-named columns from different sources and cannot see
// expressions synthesized by the binder.
type materializedViewExpressionRule struct {
	ctx                       context.Context
	fastReason                string
	rejectUnsignedSubtraction bool
}

func (materializedViewExpressionRule) MatchNode(*Node) bool  { return false }
func (materializedViewExpressionRule) IsApplyExpr() bool     { return true }
func (materializedViewExpressionRule) ApplyNode(*Node) error { return nil }
func (r *materializedViewExpressionRule) ApplyExpr(root *Expr) (*Expr, error) {
	return root, visitExecutablePlanExprTree(root, func(expr *Expr) error {
		if r.rejectUnsignedSubtraction {
			if f := expr.GetF(); f != nil {
				id, _ := function.DecodeOverloadID(f.Func.Obj)
				if id == function.MINUS {
					// Implicit casts can make the background result signed even
					// when an unsigned source operand changes its width under
					// NO_UNSIGNED_SUBTRACTION. Inspect the operands below casts.
					unsignedOperand := false
					for _, arg := range f.Args {
						_ = visitExecutablePlanExprTree(arg, func(child *Expr) error {
							unsignedOperand = unsignedOperand || types.T(child.Typ.Id).IsUnsignedInt()
							return nil
						})
					}
					if unsignedOperand || types.T(expr.Typ.Id).IsUnsignedInt() {
						return moerr.NewNotSupportedNoCtx("materialized view refresh cannot preserve NO_UNSIGNED_SUBTRACTION for unsigned subtraction")
					}
				}
			}
		}
		// DISTINCT keys are serialized bytewise. A floating-point argument
		// can have equal values with different bit patterns (e.g. signed zero).
		if f := expr.GetF(); f != nil && uint64(f.Func.Obj)&function.Distinct != 0 &&
			len(f.Args) == 1 && types.T(f.Args[0].Typ.Id).IsFloat() {
			r.fastReason = "MV_FAST_UNSUPPORTED_FLOAT_DISTINCT_KEY"
		}
		if expr.GetCol() != nil && types.T(expr.Typ.Id) == types.T_timestamp {
			return moerr.NewNotSupportedNoCtx("materialized view refresh requires a normalized DATETIME source column in place of TIMESTAMP")
		}
		return nil
	})
}

func (r *materializedViewExpressionRule) validateQuery(q *Query) error {
	rules := []VisitPlanRule{r}
	p := &Plan{Plan: &plan.Plan_Query{Query: q}}
	if err := NewVisitPlan(p, rules).Visit(r.ctx); err != nil {
		return err
	}
	return visitMissingNodeExprs(q, q.Steps, rules)
}

func buildMaterializedViewDefinition(ctx CompilerContext, stmt *tree.CreateView, createView *plan.CreateView) error {
	if stmt.RefreshTiming == tree.MaterializedViewRefreshOnDemand && stmt.RefreshMethod != tree.MaterializedViewRefreshComplete {
		return moerr.NewNotSupported(ctx.GetContext(), "materialized view ON DEMAND requires COMPLETE refresh")
	}
	sources, ok := bindMaterializedViewSources(stmt.AsSource, ctx.DefaultDatabase())
	if !ok || len(sources) == 0 || len(sources) > mvdefinition.MaxSources {
		return moerr.NewNotSupported(ctx.GetContext(), "materialized view requires 1 to 16 direct base sources or UNION ALL branches")
	}
	accountID, err := ctx.GetAccountId()
	if err != nil {
		return err
	}
	target := createView.TableDef
	d := &mvdefinition.Definition{Format: mvdefinition.Format, AccountID: accountID,
		Target: mvdefinition.Relation{Database: createView.Database, Name: target.Name}, Generation: 1,
		Method: materializedViewRefreshMethodName(stmt.RefreshMethod), Timing: materializedViewRefreshTimingName(stmt.RefreshTiming)}
	for _, column := range target.Cols {
		if !column.Hidden {
			d.Columns = append(d.Columns, column.Name)
		}
	}
	resolvedSources := make(map[string]*TableDef, len(sources))
	for _, source := range sources {
		database := string(source.SchemaName)
		name := string(source.ObjectName)
		if err := validateMaterializedViewSourceTable(ctx, database, name); err != nil {
			return err
		}
		_, def, err := ctx.Resolve(database, name, ctx.GetSnapshot(), nil)
		if err != nil {
			return err
		}
		resolvedSources[materializedViewSourceKey(database, name)] = def
		version := def.Version
		d.Sources = append(d.Sources, mvdefinition.Source{Relation: mvdefinition.Relation{Database: database, Name: name, DatabaseID: def.DbId, ID: def.TblId}, Version: &version})
	}
	// Capture public DDL and refresh SQL with the same source databases.
	// SHOW CREATE must never expose the refresh-only state projections.
	// Public DDL is replayed in the creation sql_mode (SHOW CREATE, snapshot
	// restore), so it uses the stable view formatting: literal values and
	// implicit output names survive either backslash mode. Refresh SQL is
	// always parsed in the default mode and keeps its own formatting.
	d.CreateSQL = formatViewSQL(stmt, viewDefinitionSQLMode(ctx), tree.WithViewDefinition())
	d.RefreshSQL = materializedViewRefreshSQL(stmt.AsSource)
	if resolveDivPrecisionIncrement(ctx) != function.DefaultDivPrecisionIncrement {
		division := false
		walkASTExpressions(stmt.AsSource, func(expr tree.Expr) bool {
			if binary, ok := expr.(*tree.BinaryExpr); ok && binary.Op == tree.DIV {
				division = true
			}
			return !division
		})
		if division {
			return moerr.NewNotSupported(ctx.GetContext(), "materialized view division requires the default div_precision_increment")
		}
	}
	admission := materializedViewExpressionRule{ctx: ctx.GetContext()}
	if mode, err := ctx.ResolveVariable("sql_mode", true, false); err == nil {
		if modeStr, ok := mode.(string); ok {
			admission.rejectUnsignedSubtraction = mysql.HasSQLMode(modeStr, mysql.SQLModeNoUnsignedSubtraction)
		}
	}
	if _, err := bindAndOptimizeSelectQueryWithValidator(
		plan.Query_SELECT, materializedViewRefreshCompilerContext{ctx}, DeepCopySelect(stmt.AsSource), false, true, admission.validateQuery,
	); err != nil {
		if moerr.IsMoErrCode(err, moerr.ErrInvalidInput) || moerr.IsMoErrCode(err, moerr.ErrNotSupported) {
			return err
		}
		return moerr.NewNotSupportedf(ctx.GetContext(), "materialized view background refresh query cannot bind: %v", err)
	}
	if stmt.RefreshTiming == tree.MaterializedViewRefreshOnChange && stmt.RefreshMethod != tree.MaterializedViewRefreshComplete {
		desc, stateCols, refreshSQL := buildMaterializedViewIncrementalPlan(stmt.AsSource, target.Cols, materializedViewStateTableName(createView.Database, target.Name))
		reason := admission.fastReason
		if desc == nil {
			reason = materializedViewIncrementalUnsupportedReason(stmt.AsSource)
		} else if reason == "" {
			reason = materializedViewIncrementalUnsupportedSourceReason(desc, resolvedSources)
		}
		if reason == "" {
			data, err := json.Marshal(desc)
			if err != nil {
				return err
			}
			d.Incremental = base64.StdEncoding.EncodeToString(data)
			d.RefreshSQL = refreshSQL
			if desc.StateTable != "" {
				d.State = &mvdefinition.Relation{Database: createView.Database, Name: desc.StateTable}
			}
			for _, col := range stateCols {
				col.ColId = uint64(len(target.Cols))
				col.Primary = col.Name == desc.GroupKeyColumn
				target.Cols = append(target.Cols, col)
			}
			target.Pkey = &PrimaryKeyDef{Names: []string{desc.GroupKeyColumn}, PkeyColName: desc.GroupKeyColumn}
		} else if stmt.RefreshMethod == tree.MaterializedViewRefreshFast {
			return moerr.NewNotSupportedf(ctx.GetContext(), "materialized view FAST refresh is not supported: %s", reason)
		}
	}
	if d.Incremental == "" {
		fakePK := &ColDef{
			ColId: uint64(len(target.Cols)), Name: catalog.FakePrimaryKeyColName, Hidden: true,
			Typ: Type{Id: int32(types.T_uint64), AutoIncr: true}, Default: &plan.Default{NullAbility: false},
			NotNull: true, Primary: true, Comment: materializedViewMarkerComment,
		}
		target.Cols = append(target.Cols, fakePK)
		target.Pkey = &PrimaryKeyDef{
			Names: []string{catalog.FakePrimaryKeyColName}, PkeyColName: catalog.FakePrimaryKeyColName,
		}
	}
	// The durable view kind/ViewSql is a predecessor read/write rejection barrier.
	// New catalog readers project this authenticated physical object for scanning.
	var guard ViewData
	if target.ViewSql == nil || json.Unmarshal([]byte(target.ViewSql.View), &guard) != nil {
		return mvdefinition.Invalid("missing view syntax barrier")
	}
	guard.Stmt = d.CreateSQL
	guardSQL, err := json.Marshal(guard)
	if err != nil {
		return err
	}
	target.ViewSql = &plan.ViewDef{View: string(guardSQL)}
	target.TableType = catalog.SystemViewRel
	for _, item := range target.Defs {
		if props := item.GetProperties(); props != nil {
			for _, p := range props.Properties {
				if p.Key == catalog.SystemRelAttr_Kind {
					p.Value = catalog.SystemViewRel
				}
			}
		}
	}
	if err := d.Validate(false); err != nil {
		return err
	}
	encoded, err := mvdefinition.Encode(d)
	if err != nil {
		return err
	}
	target.Defs = append(target.Defs, &plan.TableDef_DefType{Def: &plan.TableDef_DefType_Properties{Properties: &plan.PropertiesDef{Properties: []*plan.Property{{Key: mvdefinition.Property, Value: encoded}}}}})
	return nil
}

func materializedViewSourceKey(database, table string) string {
	return strings.ToLower(database) + "\x00" + strings.ToLower(table)
}

// Delta VALUES transport and serial_full currently use raw bytes. A source
// column with collation-aware equality can change comparisons or state keys;
// a floating DISTINCT value can compare equal in SQL despite a different
// signed-zero byte representation.
func materializedViewIncrementalUnsupportedSourceReason(
	desc *mvdefinition.Incremental,
	sources map[string]*TableDef,
) string {
	if desc == nil {
		return "MV_FAST_UNSUPPORTED_SOURCE_TYPE"
	}
	if len(desc.Branches) > 0 {
		for _, branch := range desc.Branches {
			if reason := materializedViewIncrementalUnsupportedSourceReason(branch.Description, sources); reason != "" {
				return reason
			}
		}
		return ""
	}
	def := sources[materializedViewSourceKey(desc.SourceDatabase, desc.SourceTable)]
	if def == nil {
		return "MV_FAST_UNSUPPORTED_SOURCE_TYPE"
	}
	// Partition parents use combined relations. Their current change reader
	// cannot supply the row IDs needed to reconstruct deleted source rows.
	if def.Partition != nil || features.IsPartitioned(def.FeatureFlag) {
		return "MV_FAST_UNSUPPORTED_PARTITION_SOURCE"
	}
	for _, name := range desc.SourceColumns {
		found := false
		for _, col := range def.Cols {
			if col != nil && strings.EqualFold(col.Name, name) {
				// The delta VALUES transport only retains the fixed-width ENUM
				// ordinal, not the source column's member definitions. Casting a
				// cell back to bare ENUM is invalid SQL. FORCE can use COMPLETE.
				if types.T(col.Typ.Id) == types.T_enum {
					return "MV_FAST_UNSUPPORTED_ENUM_SOURCE_TYPE"
				}
				// SET bitmaps in delta VALUES have no member list. Comparing
				// them as unsigned integers can change which rows match.
				if isSetPlanType(&col.Typ) {
					return "MV_FAST_UNSUPPORTED_SET_SOURCE_TYPE"
				}
				if !materializedViewIncrementalGroupTypeSupported(col.Typ) && !types.T(col.Typ.Id).IsFloat() {
					return "MV_FAST_UNSUPPORTED_SOURCE_COLLATION"
				}
				found = true
				break
			}
		}
		if !found {
			return "MV_FAST_UNSUPPORTED_SOURCE_TYPE"
		}
	}
	return ""
}
