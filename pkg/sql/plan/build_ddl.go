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
	"encoding/json"
	"fmt"
	"iter"
	"path"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/gogo/protobuf/proto"
	"github.com/matrixorigin/matrixone/pkg/internal/sqlcompat"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers"
	"github.com/matrixorigin/matrixone/pkg/vm/process"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/defines"
	"github.com/matrixorigin/matrixone/pkg/fileservice"
	indexplugin "github.com/matrixorigin/matrixone/pkg/indexplugin"
	compileplugin "github.com/matrixorigin/matrixone/pkg/indexplugin/compile"
	planplugin "github.com/matrixorigin/matrixone/pkg/indexplugin/plan"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/pb/timestamp"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/externalwrite"
	sqldatastream "github.com/matrixorigin/matrixone/pkg/sql/datastream"
	"github.com/matrixorigin/matrixone/pkg/sql/features"
	"github.com/matrixorigin/matrixone/pkg/sql/foreignext"
	"github.com/matrixorigin/matrixone/pkg/sql/foreigntvf"
	sqliceberg "github.com/matrixorigin/matrixone/pkg/sql/iceberg"
	sqlkafka "github.com/matrixorigin/matrixone/pkg/sql/kafka"
	sqlmongodb "github.com/matrixorigin/matrixone/pkg/sql/mongodb"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect/mysql"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function"
	"github.com/matrixorigin/matrixone/pkg/sql/util"
)

func getViewSecurityTypeFromContext(ctx CompilerContext) string {
	if provider, ok := ctx.(interface{ GetRestoreViewSecurityType() string }); ok {
		if securityType := provider.GetRestoreViewSecurityType(); securityType != "" {
			return securityType
		}
	}
	securityType := ""
	val, err := ctx.ResolveVariable("view_security_type", true, false)
	if err == nil {
		if s, ok := val.(string); ok {
			securityType = s
		}
	}
	securityType = strings.TrimSpace(strings.ToUpper(securityType))
	if securityType == "INVOKER" {
		return "INVOKER"
	}
	// Default to DEFINER to match SQL SECURITY behavior.
	return "DEFINER"
}

func restoreViewBindingMode(ctx CompilerContext) (mode viewBindingMode) {
	if provider, ok := ctx.(interface{ GetRestoreViewLegacyEpoch() bool }); ok {
		mode.legacyEpoch = provider.GetRestoreViewLegacyEpoch()
	}
	if provider, ok := ctx.(interface{ GetRestoreViewLegacyIntegerCast() bool }); ok {
		mode.legacyIntegerCast = provider.GetRestoreViewLegacyIntegerCast()
	}
	if provider, ok := ctx.(interface{ GetRestoreViewLegacyRightJoinUsingStar() bool }); ok {
		mode.legacyRightJoinUsingStar = provider.GetRestoreViewLegacyRightJoinUsingStar()
	}
	return mode
}

func parserSQLModeFromContext(ctx CompilerContext) *string {
	sqlMode := ""
	val, err := ctx.ResolveVariable("sql_mode", true, false)
	if err == nil {
		if s, ok := val.(string); ok {
			sqlMode = mysql.SessionSQLModeForParser(s)
		}
	}
	return &sqlMode
}

// rootSQLModeFromContext follows the parser mode of the actual root SQL text,
// which may differ from the execution session's mode.
func rootSQLModeFromContext(ctx CompilerContext) *string {
	if provider, ok := ctx.(interface{ GetRootSQLMode() (string, bool) }); ok {
		if mode, available := provider.GetRootSQLMode(); available {
			return &mode
		}
	}
	return parserSQLModeFromContext(ctx)
}

// createTableSQLForCatalog preserves the historical rel_createsql contract for
// a single-statement request, including comments, constraint names, and exact
// formatting consumed by SHOW CREATE TABLE. For a multi-statement COM_QUERY,
// GetRootSql contains the whole request and cannot identify the row's creating
// statement, so persist this statement's canonical AST instead.
func createTableSQLForCatalog(ctx CompilerContext, stmt *tree.CreateTable, create *plan.CreateTable) (string, error) {
	def := create.TableDef
	if slices.ContainsFunc(stmt.Defs, func(def tree.TableDef) bool {
		col, ok := def.(*tree.ColumnTableDef)
		return ok && usesGeneratedPlaceholder(stmt.InheritedGenerated[col.Name.ColName()], extractGeneratedAttr(col))
	}) {
		// Render the final generated definitions in ordinary SQL mode.
		// Partition metadata has not been created yet; use the parsed clause.
		renderDef, err := catalogCreateForeignKeyColumns(ctx.GetContext(), def, create.FkCols)
		if err != nil {
			return "", err
		}
		collations, tableDefault := createColumnCollations(stmt)
		var invisible []string
		for _, index := range def.Indexes {
			if !index.Visible {
				invisible = append(invisible, index.IndexName)
			}
		}
		// The SHOW renderer puts clustering last. Append both AST clauses
		// together so the partition clause precedes CLUSTER BY on replay.
		base := *renderDef
		base.ClusterBy = nil
		sql, _, err := constructCreateTableSQLWithFormat(ctx, &base, nil, false, nil, true, false, "", collations, &tableDefault, false, false, false, invisible...)
		if err != nil {
			return "", err
		}
		if stmt.PartitionOption != nil {
			sql += " " + tree.StringWithOpts(stmt.PartitionOption, dialect.MYSQL, tree.WithQuoteIdentifier(), tree.WithSingleQuoteString(), tree.WithReplayableComparisonOps())
		}
		if stmt.ClusterByOption != nil {
			sql += " " + tree.StringWithOpts(stmt.ClusterByOption, dialect.MYSQL, tree.WithQuoteIdentifier())
		}
		return sql, nil
	}

	// Partition metadata is parsed again by ALTER TABLE ADD PARTITION. Keep it
	// independent of the creating session's SQL mode, even when the request
	// contains only this statement.
	if stmt.PartitionOption != nil {
		return stmt.ReplaySQL(), nil
	}

	rootSQL := ctx.GetRootSql()
	if rootSQL != "" {
		sqlMode := rootSQLModeFromContext(ctx)
		statements, err := parsers.ParseWithSQLMode(
			ctx.GetContext(), dialect.MYSQL, rootSQL, 1, *sqlMode,
		)
		if err == nil {
			defer func() {
				for _, statement := range statements {
					statement.Free()
				}
			}()
			if len(statements) == 1 {
				if create, ok := statements[0].(*tree.CreateTable); ok && create.IsAsLike {
					// Only the rewritten statement carries the source declarations.
					return stmt.ReplaySQL(), nil
				}
				return rootSQL, nil
			}
		}
	}
	return stmt.ReplaySQL(), nil
}

// CREATE has local FK names before the engine assigns column IDs. Give the
// renderer its own positional IDs, which also match CREATE's self-FK IDs.
func catalogCreateForeignKeyColumns(ctx context.Context, def *TableDef, names []*plan.FkColName) (*TableDef, error) {
	if len(def.Fkeys) == 0 {
		return def, nil
	}
	if len(def.Fkeys) != len(names) {
		return nil, moerr.NewInternalError(ctx, "missing local foreign key columns in CREATE")
	}
	renderDef := DeepCopyTableDef(def, true)
	ids := make(map[string]uint64, len(renderDef.Cols))
	for i, col := range renderDef.Cols {
		col.ColId = uint64(i)
		ids[col.Name] = col.ColId
	}
	for i, fk := range renderDef.Fkeys {
		if len(fk.Cols) != len(names[i].GetCols()) {
			return nil, moerr.NewInternalErrorf(ctx, "invalid local columns for foreign key %s", fk.Name)
		}
		for j, name := range names[i].Cols {
			id, ok := ids[name]
			if !ok {
				return nil, moerr.NewInternalErrorf(ctx, "missing foreign key column %s", name)
			}
			fk.Cols[j] = id
		}
	}
	return renderDef, nil
}

func rejectViewTemporaryTables(ctx context.Context, nodes []*plan.Node) error {
	for _, node := range nodes {
		if node == nil || node.NodeType != plan.Node_TABLE_SCAN || node.TableDef == nil {
			continue
		}
		if !node.TableDef.IsTemporary && node.TableDef.TableType != catalog.SystemTemporaryTable {
			continue
		}

		tableName := node.TableDef.OriginalName
		if tableName == "" {
			tableName = node.TableDef.Name
		}
		return moerr.NewViewSelectTmpTable(ctx, tableName)
	}
	return nil
}

func genViewTableDef(ctx CompilerContext, stmt *tree.Select, colNames tree.IdentifierList) (*plan.TableDef, error) {
	var tableDef plan.TableDef
	var domainTypes map[int]*plan.Type
	validate := func(builder *QueryBuilder, bindCtx *BindContext) error {
		if err := rejectViewTemporaryTables(ctx.GetContext(), builder.qry.Nodes); err != nil {
			return err
		}
		if err := rejectViewTemporaryTables(ctx.GetContext(), builder.windowValidationScans); err != nil {
			return err
		}
		// ENUM/SET are projected as display strings. Preserve their exact
		// logical provenance before optimization remaps those projections;
		// explicit casts and other string expressions have no such provenance.
		domainTypes = make(map[int]*plan.Type)
		for i := range bindCtx.headings {
			if typ := bindCtx.mysqlSpecialOrderTypeForProject(int32(i)); typ != nil {
				domainTypes[i] = typ
			}
		}
		return nil
	}

	mode := restoreViewBindingMode(ctx)
	stmtPlan, err := bindAndOptimizeSelectQueryWithValidator(plan.Query_SELECT, ctx, viewSelectSource(stmt), false, true, false, mode, validate)
	if err != nil {
		return nil, err
	}

	query := stmtPlan.GetQuery()
	projectList := query.Nodes[query.Steps[len(query.Steps)-1]].ProjectList
	if len(colNames) > 0 && len(colNames) != len(projectList) {
		return nil, moerr.NewViewWrongList(ctx.GetContext())
	}
	cols := make([]*plan.ColDef, len(projectList))
	for idx, expr := range projectList {
		name := query.Headings[idx]
		originName := ""
		if len(colNames) > 0 {
			originName = string(colNames[idx])
			name = originName
		}
		cols[idx] = &plan.ColDef{
			Name:       sqlcompat.ToLower(name),
			OriginName: originName,
			Alg:        plan.CompressType_Lz4,
			Typ:        expr.Typ,
			Default: &plan.Default{
				NullAbility:  !expr.Typ.NotNullable,
				Expr:         nil,
				OriginString: "",
			},
		}
		if typ := domainTypes[idx]; typ != nil {
			cols[idx].Typ = *typ
			cols[idx].Typ.NotNullable = expr.Typ.NotNullable
		}
	}
	tableDef.Cols = cols

	// Check alter and change the viewsql.
	rootSQL := ctx.GetRootSql()
	sqlMode := rootSQLModeFromContext(ctx)
	viewSql := cleanHint(rootSQL, *sqlMode)
	if body := strings.TrimLeft(viewSql, " \t\r\n"); len(body) != 0 {
		if body[0] == 'A' {
			viewSql = strings.Replace(viewSql, "ALTER", "CREATE", 1)
		}
		if body[0] == 'a' {
			viewSql = strings.Replace(viewSql, "alter", "create", 1)
		}
	}

	viewData, err := json.Marshal(ViewData{
		Stmt:                    viewSql,
		DefaultDatabase:         ctx.DefaultDatabase(),
		SQLMode:                 sqlMode,
		SecurityType:            getViewSecurityTypeFromContext(ctx),
		RightJoinUsingStarOrder: !mode.legacyRightJoinUsingStar,
		IntegerCastDiagnostics:  !mode.legacyIntegerCast,
		FreshEpochSemantics:     !mode.legacyEpoch,
	})
	if err != nil {
		return nil, err
	}
	tableDef.ViewSql = &plan.ViewDef{
		View: string(viewData),
	}
	properties := []*plan.Property{
		{
			Key:   catalog.SystemRelAttr_Kind,
			Value: catalog.SystemViewRel,
		},
		{
			Key:   catalog.SystemRelAttr_CreateSQL,
			Value: rootSQL,
		},
	}
	tableDef.Defs = append(tableDef.Defs, &plan.TableDef_DefType{
		Def: &plan.TableDef_DefType_Properties{
			Properties: &plan.PropertiesDef{
				Properties: properties,
			},
		},
	})

	return &tableDef, nil
}

func genAsSelectCols(ctx CompilerContext, stmt *tree.Select, isPrepareStmt bool) ([]*ColDef, *Query, error) {
	var err error
	var rootId int32
	builder := NewQueryBuilder(plan.Query_SELECT, ctx, isPrepareStmt, false)
	bindCtx := NewBindContext(builder, nil)

	getTblAndColName := func(relPos, colPos int32) (string, string) {
		name := builder.nameByColRef[[2]int32{relPos, colPos}]
		// name pattern: tableName.colName
		splits := strings.Split(name, ".")
		if len(splits) < 2 {
			return "", ""
		}
		return splits[0], splits[1]
	}

	if s, ok := stmt.Select.(*tree.ParenSelect); ok {
		stmt = s.Select
	}
	if rootId, err = builder.bindSelect(stmt, bindCtx, true); err != nil {
		return nil, nil, err
	}
	builder.qry.Steps = append(builder.qry.Steps, rootId)
	rootNode := builder.qry.Nodes[rootId]

	cols := make([]*plan.ColDef, len(rootNode.ProjectList))
	for i, expr := range rootNode.ProjectList {
		defaultVal := &plan.Default{}
		typ := &expr.Typ
		switch e := expr.Expr.(type) {
		case *plan.Expr_Col:
			// A direct projection inherits the executable default, not just
			// its display SQL. Use the original binding before optimization
			// remaps column positions, including when the output is aliased.
			if binding := bindCtx.bindingByTag[e.Col.RelPos]; binding != nil {
				pos := e.Col.ColPos
				if pos >= 0 && int(pos) < len(binding.defaults) && binding.defaults[pos] != nil {
					defaultVal = DeepCopyDefault(binding.defaults[pos])
				}
			}
		case *plan.Expr_F:
			// enum
			if validMySQLSpecialDisplayCall(e.F) && e.F.Args[1].GetCol() != nil {
				// cast_index_to_value('apple,banana,orange', cast(col_name as T_uint16))
				colRef := e.F.Args[1].GetCol()
				tblName, colName := getTblAndColName(colRef.RelPos, colRef.ColPos)
				if binding, ok := bindCtx.bindingByTable[tblName]; ok {
					typ = binding.types[binding.colIdByName[colName]]
				}
			}
		}
		// Reuse the logical ENUM type across a transparent projection, such as
		// an ENUM combined with NULL by a set operation.
		if domain := bindCtx.mysqlSpecialOrderTypeForProject(int32(i)); isEnumPlanType(domain) &&
			builder.canProjectEnumOrdinal(expr, domain) {
			typ = domain
		}
		if types.T(typ.Id) == types.T_any {
			return nil, nil, moerr.NewNotSupportedf(ctx.GetContext(), "unresolved type for CTAS column %s", bindCtx.headings[i])
		}
		defaultVal.NullAbility = ctasExprCanBeNull(expr)
		cols[i] = &plan.ColDef{
			Name:    sqlcompat.ToLower(bindCtx.headings[i]),
			Alg:     plan.CompressType_Lz4,
			Typ:     *typ,
			Default: defaultVal,
		}
	}
	// PREPARE must see every placeholder, including unused projections that
	// optimization can prune. Keep its complete binding graph independently.
	var prepareQuery *Query
	if isPrepareStmt {
		prepareQuery = DeepCopyQuery(builder.qry)
		// DeepCopyQuery shares Steps; createQuery rewrites these root IDs.
		prepareQuery.Steps = slices.Clone(builder.qry.Steps)
	}
	// Capture source defaults and special types before optimization remaps the
	// bindings, but derive constraints from the final materialized output.
	query, err := builder.createQuery()
	if err != nil {
		return nil, nil, err
	}
	output := query.Nodes[query.Steps[len(query.Steps)-1]].ProjectList
	for i, expr := range output {
		// Preserve CTAS-only nullability (explicit DATETIME casts) even if
		// optimization folds the expression into a non-NULL literal.
		col := cols[i]
		ctasNullable := col.Typ.NotNullable && col.Default.NullAbility
		col.Typ.NotNullable = expr.Typ.NotNullable
		col.Default.NullAbility = ctasNullable || ctasExprCanBeNull(expr)

		// CTAS infers a new table schema. Strip the source's AUTO_INCREMENT
		// attribute and use the integer type's zero default for required
		// columns. Nullable projections keep their NULL default. Explicit
		// target definitions are applied later by buildTableDefs.
		inheritedAutoIncr := col.Typ.AutoIncr
		col.Typ.AutoIncr = false
		if inheritedAutoIncr && !col.Default.NullAbility && col.Default.Expr == nil && col.Default.OriginString == "" {
			if zero, ok := ctasAutoIncrZeroDefaultExpr(col.Typ); ok {
				col.Default.Expr = zero
				col.Default.OriginString = "0"
			}
		}
	}
	if prepareQuery != nil {
		query = prepareQuery
	}
	return cols, query, nil
}

func ctasAutoIncrZeroDefaultExpr(typ plan.Type) (*plan.Expr, bool) {
	var lit *plan.Expr_Lit
	switch types.T(typ.Id) {
	case types.T_int8:
		lit = makePlan2Int8ConstExpr(0)
	case types.T_int16:
		lit = makePlan2Int16ConstExpr(0)
	case types.T_int32:
		lit = makePlan2Int32ConstExpr(0)
	case types.T_int64:
		lit = makePlan2Int64ConstExpr(0)
	case types.T_uint8:
		lit = makePlan2Uint8ConstExpr(0)
	case types.T_uint16:
		lit = makePlan2Uint16ConstExpr(0)
	case types.T_uint32:
		lit = makePlan2Uint32ConstExpr(0)
	case types.T_uint64:
		if isSetPlanType(&typ) {
			return nil, false
		}
		lit = makePlan2Uint64ConstExpr(0)
	default:
		return nil, false
	}
	typ.NotNullable = true
	typ.AutoIncr = false
	return &plan.Expr{
		Expr: lit,
		Typ:  typ,
	}, true
}

func ctasExprCanBeNull(expr *Expr) bool {
	if !expr.Typ.NotNullable {
		return true
	}

	// MySQL CTAS creates nullable columns for explicit DATETIME casts, even
	// when the source expression is a non-NULL literal. Keep this CTAS-only
	// metadata rule separate from normal expression nullability propagation.
	fn := expr.GetF()
	return fn != nil && fn.Func != nil && fn.Func.ObjName == "cast" &&
		types.T(expr.Typ.Id) == types.T_datetime
}

func viewSelectSource(stmt *tree.Select) *tree.Select {
	if paren, ok := stmt.Select.(*tree.ParenSelect); ok {
		return paren.Select
	}
	return stmt
}

// CollectRestoreViewDependencies binds a stored view against the restore
// snapshot to discover dependency edges. Only the edges leave this builder.
func CollectRestoreViewDependencies(ctx CompilerContext, stmt *tree.CreateView, restoreSnapshot *Snapshot, resolveSubscription func(string) (*SubscriptionMeta, error)) ([]string, error) {
	builder := NewQueryBuilder(plan.Query_SELECT, ctx, false, true)
	builder.viewBindingMode = restoreViewBindingMode(ctx)
	if IsSnapshotValid(restoreSnapshot) {
		builder.viewDependencySnapshot = restoreSnapshot
		builder.resolveRestoreViewSubscription = resolveSubscription
	}
	bindCtx := NewBindContext(builder, nil)
	if snapshot := ctx.GetSnapshot(); IsSnapshotValid(snapshot) {
		bindCtx.snapshot = snapshot
	}
	if _, err := builder.bindSelect(viewSelectSource(stmt.AsSource), bindCtx, true); err != nil {
		return nil, err
	}
	return bindCtx.views, nil
}

func buildCreateView(stmt *tree.CreateView, ctx CompilerContext) (*Plan, error) {
	viewName := stmt.Name.ObjectName

	createView := &plan.CreateView{
		Replace:     stmt.Replace,
		IfNotExists: stmt.IfNotExists,
		TableDef: &TableDef{
			Name: string(viewName),
		},
	}

	// get database name
	if len(stmt.Name.SchemaName) == 0 {
		createView.Database = ""
	} else {
		createView.Database = string(stmt.Name.SchemaName)
	}
	if len(createView.Database) == 0 {
		createView.Database = ctx.DefaultDatabase()
	}

	snapshot := &Snapshot{TS: &timestamp.Timestamp{}}
	if IsSnapshotValid(ctx.GetSnapshot()) {
		snapshot = ctx.GetSnapshot()
	}

	if sub, err := ctx.GetSubscriptionMeta(createView.Database, snapshot); err != nil {
		return nil, err
	} else if sub != nil {
		return nil, moerr.NewInternalError(ctx.GetContext(), "cannot create view in subscription database")
	}

	if stmt.Replace && !stmt.IfNotExists {
		ctx.SetBuildingAlterView(true, createView.Database, string(viewName))
		defer ctx.SetBuildingAlterView(false, "", "")
	}

	tableDef, err := genViewTableDef(ctx, stmt.AsSource, stmt.ColNames)
	if err != nil {
		return nil, err
	}

	createView.TableDef.Cols = tableDef.Cols
	createView.TableDef.ViewSql = tableDef.ViewSql
	createView.TableDef.Defs = tableDef.Defs

	return &Plan{
		Plan: &plan.Plan_Ddl{
			Ddl: &plan.DataDefinition{
				DdlType: plan.DataDefinition_CREATE_VIEW,
				Definition: &plan.DataDefinition_CreateView{
					CreateView: createView,
				},
			},
		},
	}, nil
}

// Only an explicit type is a property of the statement. An ALTER without
// AS must inherit its columns from the row locked by each execution attempt.
func buildSequenceTableDef(ctx CompilerContext, def *TableDef, typ tree.ResolvableTypeReference) error {
	if typ != nil {
		t, err := getTypeFromAst(ctx.GetContext(), typ)
		if err != nil {
			return err
		}
		def.Cols = SequenceColumns(t)
	}
	def.Pkey = &PrimaryKeyDef{
		Names:       []string{Sequence_cols_name[4]},
		PkeyColName: Sequence_cols_name[4],
	}
	def.Defs = []*plan.TableDef_DefType{{
		Def: &plan.TableDef_DefType_Properties{
			Properties: &plan.PropertiesDef{Properties: []*plan.Property{
				{Key: catalog.SystemRelAttr_Kind, Value: catalog.SystemSequenceRel},
				{Key: catalog.SystemRelAttr_CreateSQL, Value: ctx.GetRootSql()},
			}},
		},
	}}
	return nil
}

// SequenceColumns describes the single row shared by CREATE and ALTER.
// Only the position, bounds and start use the sequence's integer type.
func SequenceColumns(typ plan.Type) []*plan.ColDef {
	cols := make([]*plan.ColDef, len(Sequence_cols_name))
	for i, name := range Sequence_cols_name {
		colType := typ
		switch i {
		case 4:
			colType = plan.Type{Id: int32(types.T_int64)}
		case 5, 6:
			colType = plan.Type{Id: int32(types.T_bool)}
		}
		cols[i] = &plan.ColDef{
			Name:    name,
			Alg:     plan.CompressType_Lz4,
			Typ:     colType,
			Primary: i == 4,
			Default: &plan.Default{NullAbility: true},
		}
	}
	return cols
}

func buildDropSequence(stmt *tree.DropSequence, ctx CompilerContext) (*Plan, error) {
	dropSequence := &plan.DropSequence{
		IfExists: stmt.IfExists,
	}
	if len(stmt.Names) != 1 {
		return nil, moerr.NewNotSupportedf(ctx.GetContext(), "drop multiple (%d) Sequence in one statement", len(stmt.Names))
	}
	dropSequence.Database = string(stmt.Names[0].SchemaName)
	if dropSequence.Database == "" {
		dropSequence.Database = ctx.DefaultDatabase()
	}
	dropSequence.Table = string(stmt.Names[0].ObjectName)

	obj, tableDef, err := ctx.Resolve(dropSequence.Database, dropSequence.Table, nil)
	if err != nil {
		return nil, err
	}
	if tableDef == nil || tableDef.TableType != catalog.SystemSequenceRel {
		if !dropSequence.IfExists {
			return nil, moerr.NewNoSuchSequence(ctx.GetContext(), dropSequence.Database, dropSequence.Table)
		}
		dropSequence.Table = ""
	}
	if obj != nil && obj.PubInfo != nil {
		return nil, moerr.NewInternalError(ctx.GetContext(), "cannot drop sequence in subscription database")
	}

	return &Plan{
		Plan: &plan.Plan_Ddl{
			Ddl: &plan.DataDefinition{
				DdlType: plan.DataDefinition_DROP_SEQUENCE,
				Definition: &plan.DataDefinition_DropSequence{
					DropSequence: dropSequence,
				},
			},
		},
	}, nil
}

func buildAlterSequence(stmt *tree.AlterSequence, ctx CompilerContext) (*Plan, error) {
	if stmt.Type == nil && stmt.IncrementBy == nil && stmt.MaxValue == nil && stmt.MinValue == nil && stmt.StartWith == nil && stmt.Cycle == nil {
		return nil, moerr.NewSyntaxErrorf(ctx.GetContext(), "synatx error, %s has nothing to alter", string(stmt.Name.ObjectName))
	}

	alterSequence := &plan.AlterSequence{
		IfExists: stmt.IfExists,
		TableDef: &TableDef{
			Name: string(stmt.Name.ObjectName),
		},
	}
	// Get database name.
	if len(stmt.Name.SchemaName) == 0 {
		alterSequence.Database = ctx.DefaultDatabase()
	} else {
		alterSequence.Database = string(stmt.Name.SchemaName)
	}

	if sub, err := ctx.GetSubscriptionMeta(alterSequence.Database, nil); err != nil {
		return nil, err
	} else if sub != nil {
		return nil, moerr.NewInternalError(ctx.GetContext(), "cannot alter sequence in subscription database")
	}

	var typ tree.ResolvableTypeReference
	if stmt.Type != nil {
		typ = stmt.Type.Type
	}
	if err := buildSequenceTableDef(ctx, alterSequence.TableDef, typ); err != nil {
		return nil, err
	}

	return &Plan{
		Plan: &plan.Plan_Ddl{
			Ddl: &plan.DataDefinition{
				DdlType: plan.DataDefinition_ALTER_SEQUENCE,
				Definition: &plan.DataDefinition_AlterSequence{
					AlterSequence: alterSequence,
				},
			},
		},
	}, nil
}

func buildCreateSequence(stmt *tree.CreateSequence, ctx CompilerContext) (*Plan, error) {
	createSequence := &plan.CreateSequence{
		IfNotExists: stmt.IfNotExists,
		TableDef: &TableDef{
			Name: string(stmt.Name.ObjectName),
		},
	}
	// Get database name.
	if len(stmt.Name.SchemaName) == 0 {
		createSequence.Database = ctx.DefaultDatabase()
	} else {
		createSequence.Database = string(stmt.Name.SchemaName)
	}

	if sub, err := ctx.GetSubscriptionMeta(createSequence.Database, nil); err != nil {
		return nil, err
	} else if sub != nil {
		return nil, moerr.NewInternalError(ctx.GetContext(), "cannot create sequence in subscription database")
	}

	if err := buildSequenceTableDef(ctx, createSequence.TableDef, stmt.Type); err != nil {
		return nil, err
	}

	return &Plan{
		Plan: &plan.Plan_Ddl{
			Ddl: &plan.DataDefinition{
				DdlType: plan.DataDefinition_CREATE_SEQUENCE,
				Definition: &plan.DataDefinition_CreateSequence{
					CreateSequence: createSequence,
				},
			},
		},
	}, nil
}

// preserveIndexSessionVars re-attaches algo_params.session_vars from the source
// table def onto a freshly-built CLONE/LIKE plan's matching index defs.
// ConstructCreateTableSQL rebuilds each index from its flat options only and
// drops session_vars (it isn't an index option), so without this the clone (the
// restore mechanism) loses the captured build-time vars — e.g.
// kmeans_train_percent — that the background restore reindex needs to reproduce
// the original build instead of falling back to defaults.
func preserveIndexSessionVars(p *Plan, src *plan.TableDef) error {
	if p == nil || src == nil {
		return nil
	}
	ct := p.GetDdl().GetCreateTable()
	if ct == nil || ct.GetTableDef() == nil {
		return nil
	}
	for _, ni := range ct.GetTableDef().Indexes {
		for _, si := range src.Indexes {
			if !sameIndexName(si.IndexName, ni.IndexName) || si.IndexAlgoTableType != ni.IndexAlgoTableType {
				continue
			}
			// CREATE folds parsed index identifiers. LIKE and CLONE must
			// retain the spelling published by a case-only rename.
			ni.IndexName = si.IndexName
			sv, err := catalog.IndexParamsSessionVars(si.IndexAlgoParams)
			if err != nil {
				return err
			}
			if len(sv) == 0 {
				break // source carries no session_vars — nothing to preserve
			}
			flat, err := catalog.IndexParamsStringToMap(ni.IndexAlgoParams)
			if err != nil {
				return err
			}
			merged, err := catalog.IndexParamsMapToJsonStringWithSessionVars(flat, sv)
			if err != nil {
				return err
			}
			ni.IndexAlgoParams = merged
			break
		}
	}
	return nil
}

// preserveChecksForCreateLike installs the source's structured CHECK metadata
// without reparsing expressions written under a different SQL mode.
func preserveChecksForCreateLike(ctx context.Context, target, source *TableDef) error {
	for _, check := range source.Checks {
		if check == nil {
			continue
		}
		bound, err := replayBoundSchemaExpr(ctx, check.Check, source.Cols, target.Cols)
		if err != nil {
			return err
		}
		target.Checks = append(target.Checks, &plan.CheckDef{
			Name: check.Name, Check: bound, OriginSql: check.OriginSql,
		})
		target.SetCheckEnforced(check.Name, source.CheckEnforced(check.Name))
	}
	return nil
}

func bindLegacyChecks(
	ctx CompilerContext,
	tableDef *plan.TableDef,
	sqlMode string,
) (*plan.TableDef, bool, error) {
	stmt, err := parsers.ParseOneWithSQLMode(
		ctx.GetContext(),
		dialect.MYSQL,
		tableDef.Createsql,
		ctx.GetLowerCaseTableNames(),
		sqlMode,
	)
	if err != nil {
		return nil, false, err
	}
	defer stmt.Free()

	if _, ok := stmt.(*tree.CloneTable); ok {
		// CLONE stores provenance SQL, not inline constraints. Its constraints
		// are already persisted in TableDef.Checks by the clone planner.
		return nil, true, nil
	}
	createStmt, ok := stmt.(*tree.CreateTable)
	if !ok {
		return nil, true, moerr.NewInvalidInput(
			ctx.GetContext(),
			"legacy CHECK metadata is not a CREATE TABLE statement",
		)
	}

	scratch := &plan.TableDef{
		Name: tableDef.Name,
		Cols: tableDef.Cols,
	}
	// Pre-upgrade tables with SQL-only CHECKs predate diagnostic integer CAST.
	legacyBindCtx := context.WithValue(ctx.GetContext(), legacyIntegerCastBindingKey{}, true)
	for _, def := range createStmt.Defs {
		switch typedDef := def.(type) {
		case *tree.CheckIndex:
			if err := appendCheckDefWithContext(ctx, legacyBindCtx, scratch, typedDef.ConstraintSymbol, typedDef.Expr, -1, nil, typedDef.Enforced); err != nil {
				return nil, true, err
			}
		case *tree.ColumnTableDef:
			for _, attr := range typedDef.Attributes {
				check, ok := attr.(*tree.AttributeCheckConstraint)
				if !ok {
					continue
				}
				columnPos := slices.IndexFunc(
					tableDef.Cols,
					func(col *plan.ColDef) bool { return col.Name == typedDef.Name.ColName() },
				)
				if columnPos == -1 {
					return nil, true, moerr.NewInvalidInputf(
						ctx.GetContext(),
						"legacy CHECK column '%s' does not exist",
						typedDef.Name.ColNameOrigin(),
					)
				}
				if err := appendCheckDefWithContext(ctx, legacyBindCtx, scratch, check.Name, check.Expr, columnPos, nil, check.Enforced); err != nil {
					return nil, true, err
				}
			}
		}
	}
	return scratch, true, nil
}

// A CHECK clause starts with a keyword followed by a parenthesized
// expression. Names, comments, and string literals can also contain "CHECK".
// Leave non-CREATE and malformed metadata for the parser to diagnose.
func mayHaveLegacyCheck(sql string, modes []string) bool {
	for _, mode := range modes {
		scanner := mysql.NewScannerWithSQLMode(dialect.MYSQL, sql, mysql.ParseSQLModeFlags(mode))
		first := 0
		previous := 0
		for {
			token, _ := scanner.Scan()
			if token == 0 {
				break
			}
			if first == 0 {
				first = token
				if first != mysql.CREATE {
					mysql.PutScanner(scanner)
					return true
				}
			}
			if token == mysql.LEX_ERROR || previous == mysql.CHECK && token == '(' {
				mysql.PutScanner(scanner)
				return true
			}
			previous = token
		}
		mysql.PutScanner(scanner)
	}
	return false
}

func equalCheckDefs(left, right []*plan.CheckDef) bool {
	if len(left) != len(right) {
		return false
	}
	for i := range left {
		if !proto.Equal(left[i], right[i]) {
			return false
		}
	}
	return true
}

// recoverLegacyChecks rebuilds structured CHECK metadata for
// pre-upgrade tables, whose catalog rows contain only the original CREATE SQL.
// The old catalog did not record the creating SQL mode, so recovery must not
// silently choose between two valid but semantically different parses.
func recoverLegacyChecks(ctx CompilerContext, tableDef *plan.TableDef) error {
	if tableDef == nil || len(tableDef.Checks) > 0 || tableDef.Createsql == "" ||
		(tableDef.TableType == catalog.SystemExternalRel || tableDef.TableType == catalog.SystemViewRel) ||
		!strings.Contains(strings.ToUpper(tableDef.Createsql), "CHECK") {
		return nil
	}

	modes := mysql.ParserSQLModeCombinations()
	if !mayHaveLegacyCheck(tableDef.Createsql, modes) {
		return nil
	}

	var canonicalChecks []*plan.CheckDef
	var notEnforced []string
	var firstParseErr error
	var firstBindErr error
	parsedModes := 0
	successfulModes := 0
	for _, sqlMode := range modes {
		checks, parsed, err := bindLegacyChecks(ctx, tableDef, sqlMode)
		if !parsed {
			if firstParseErr == nil {
				firstParseErr = err
			}
			continue
		}
		parsedModes++
		if err != nil {
			if firstBindErr == nil {
				firstBindErr = err
			}
			continue
		}
		var currentChecks []*plan.CheckDef
		var currentNotEnforced []string
		if checks != nil {
			currentChecks = checks.GetChecks()
			currentNotEnforced = checks.NotEnforcedChecks()
		}
		if successfulModes == 0 {
			canonicalChecks = currentChecks
			notEnforced = currentNotEnforced
		} else if !equalCheckDefs(canonicalChecks, currentChecks) || !slices.Equal(notEnforced, currentNotEnforced) {
			return moerr.NewInvalidInput(
				ctx.GetContext(),
				"cannot recover legacy CHECK constraints with ambiguous SQL mode",
			)
		}
		successfulModes++
	}

	switch {
	case successfulModes > 0 && firstBindErr != nil:
		return moerr.NewInvalidInput(
			ctx.GetContext(),
			"cannot recover legacy CHECK constraints with ambiguous SQL mode",
		)
	case successfulModes > 0:
		tableDef.Checks = canonicalChecks
		for _, name := range notEnforced {
			tableDef.SetCheckEnforced(name, false)
		}
	case parsedModes > 0:
		return firstBindErr
	default:
		return firstParseErr
	}
	return nil
}

// Copy the table header before attaching schema recovered from its declaration.
func tableDefForSchemaReplay(ctx CompilerContext, tableDef *plan.TableDef) (*plan.TableDef, error) {
	source := *tableDef
	if err := recoverLegacyChecks(ctx, &source); err != nil {
		return nil, err
	}
	if err := MigrateLegacyCatalogTableDef(ctx.GetContext(), &source); err != nil {
		return nil, err
	}
	if err := recoverLegacyGeneratedOrigins(ctx.GetContext(), &source); err != nil {
		return nil, err
	}
	return &source, nil
}

func validateTableComment(ctx context.Context, tableName, comment string) error {
	if getNumOfCharacters(comment) > maxLengthOfTableComment {
		return moerr.NewInvalidInputf(ctx, "comment for field '%s' is too long", tableName)
	}
	return nil
}

func buildCreateTable(
	ctx CompilerContext,
	stmt *tree.CreateTable,
	cloneStmt *tree.CloneTable,
	isPrepareStmt bool,
) (*Plan, error) {

	if stmt.IsAsLike {
		var err error
		oldTable := stmt.LikeTableName
		newTable := stmt.Table
		tblName := string(oldTable.ObjectName)
		dbName := string(oldTable.SchemaName)

		snapshot := ctx.GetSnapshot()

		if dbName, err = databaseIsValid(getSuitableDBName(dbName, ""), ctx, snapshot); err != nil {
			return nil, err
		}

		// check if the database is a subscription
		sub, err := ctx.GetSubscriptionMeta(dbName, snapshot)
		if err != nil {
			return nil, err
		}
		if sub != nil {
			ctx.SetQueryingSubscription(sub)
			defer func() {
				ctx.SetQueryingSubscription(nil)
			}()
		}

		ref, tableDef, err := ctx.Resolve(dbName, tblName, snapshot)
		if err != nil {
			return nil, err
		}
		if tableDef == nil {
			return nil, moerr.NewNoSuchTable(ctx.GetContext(), dbName, tblName)
		}
		hadStructuredChecks := len(tableDef.Checks) > 0
		tableDef, err = tableDefForSchemaReplay(ctx, tableDef)
		if err != nil {
			return nil, err
		}
		// Schema replay returned a private definition. LIKE copies indexes
		// without the source relationships. CLONE still needs the keys.
		if cloneStmt == nil {
			tableDef.Fkeys = nil
		}
		recoveredLegacyChecks := !hadStructuredChecks && len(tableDef.Checks) > 0
		if len(tableDef.Checks) > 0 {
			if err := requireCheckConstraintProtocol(ctx.GetContext(), ctx.GetProcess()); err != nil {
				return nil, err
			}
		}
		// TODO WHY?
		if tableDef.TableType == catalog.SystemViewRel || tableDef.TableType == catalog.SystemExternalRel {
			isIceberg, err := IsIcebergTableDef(ctx.GetContext(), tableDef)
			if err != nil {
				return nil, err
			}
			if isIceberg {
				return nil, moerr.NewInvalidInputf(ctx.GetContext(), "cannot create table like Iceberg table mapping %s.%s", dbName, tblName)
			}
			return nil, moerr.NewInternalErrorf(ctx.GetContext(), "%s.%s is not BASE TABLE", dbName, tblName)
		}

		// MySQL assigns new names to copied CHECKs. Never rename a
		// shared source constraint when rendering the clone's CREATE SQL.
		// CLONE also drives snapshot restore and must retain the original names.
		if cloneStmt == nil && len(tableDef.Checks) > 0 {
			cloned := *tableDef
			// CHECK names are regenerated for a LIKE target. Re-key the
			// enforcement exceptions with the regenerated names so the state
			// follows the constraint instead of the source spelling.
			cloned.Props = slices.DeleteFunc(slices.Clone(tableDef.Props), func(prop *plan.PropertyDef) bool {
				return prop != nil && prop.GetKey() == "mo_check_not_enforced"
			})
			cloned.Checks = make([]*plan.CheckDef, len(tableDef.Checks))
			for i, check := range tableDef.Checks {
				if check != nil {
					copyCheck := *check
					copyCheck.Name = fmt.Sprintf("%s_chk_%d", newTable.ObjectName, i+1)
					cloned.Checks[i] = &copyCheck
					if !tableDef.CheckEnforced(check.Name) {
						cloned.SetCheckEnforced(copyCheck.Name, false)
					}
				}
			}
			tableDef = &cloned
		}
		invisibleIndexes, err := invisibleIndexesForReplay(ctx, ref, tableDef, snapshot)
		if err != nil {
			return nil, err
		}
		tableDef.Name = string(newTable.ObjectName)
		tableDef.DbName = string(newTable.SchemaName)
		if len(tableDef.DbName) == 0 {
			tableDef.DbName = ctx.DefaultDatabase()
		}
		tableDef.IsTemporary = stmt.Temporary

		// Partition rebuilds replay the canonical SQL, including its CHECKs.
		// Ordinary LIKE can carry CHECKs as structured metadata.
		includeChecks := recoveredLegacyChecks || tableDef.Partition != nil
		columnCollations, tableDefault := declaredColumnCollations(ctx.GetContext(), tableDef)
		_, newStmt, err := constructCreateTableSQLWithFormat(
			ctx, tableDef, snapshot, true, cloneStmt, includeChecks, false, "", columnCollations, &tableDefault, false, true, true, invisibleIndexes...,
		)
		if err != nil {
			return nil, err
		}
		if stmtLike, ok := newStmt.(*tree.CreateTable); ok {
			// ConstructCreateTableSQL emits a bare `CREATE TABLE ...` without the
			// IF NOT EXISTS clause, so propagate the original flag. Otherwise
			// `CREATE TABLE IF NOT EXISTS T LIKE S` errors with "table already
			// exists" when T exists instead of being a no-op (issue #25119).
			stmtLike.IfNotExists = stmt.IfNotExists
			stmtLike.InheritedTableDefault = tree.NewInheritedTableDefault(tableDef)
			stmtLike.InheritedEnumSetTypes = tree.InheritedEnumSetTypes(tableDef)
			stmtLike.InheritedDefaults = tree.InheritedDefaults(tableDef)
			stmtLike.InheritedGenerated = tree.InheritedGeneratedForReplay(tableDef)
			if includeChecks {
				stmtLike.InheritedChecks = tree.InheritedChecks(tableDef)
			}
			if cloneStmt != nil {
				legacyBinaryPrefix, err := catalog.LegacyBinaryPrefixIndexNames(tableDef)
				if err != nil {
					return nil, err
				}
				stmtLike.InheritedLegacyBinaryPrefixIndexes = legacyBinaryPrefix
			}
			p, err := buildCreateTable(ctx, stmtLike, nil, isPrepareStmt)
			if err != nil {
				return nil, err
			}
			// ConstructCreateTableSQL above rebuilds each index from its flat
			// options only (session_vars is not an index option), so re-attach the
			// source's algo_params.session_vars onto the clone — otherwise the
			// restore reindex loses the captured build-time vars (e.g.
			// kmeans_train_percent) and falls back to defaults.
			if err := preserveIndexSessionVars(p, tableDef); err != nil {
				return nil, err
			}
			if isPartitionedTableDef(tableDef) {
				if err := orderPartitionCreateIndexes(ctx.GetContext(), stmtLike, p.GetDdl().GetCreateTable(), tableDef.Indexes, false); err != nil {
					return nil, err
				}
			}
			if !includeChecks {
				if err := preserveChecksForCreateLike(ctx.GetContext(), p.GetDdl().GetCreateTable().TableDef, tableDef); err != nil {
					return nil, err
				}
			}
			return p, nil
		}

		return nil, moerr.NewInternalError(ctx.GetContext(), "rewrite for create table like failed")
	}

	var defaultCharset uint32
	var unsupportedDefault *plan.EnumUnsupportedDefault
	if inherited := stmt.InheritedTableDefault; inherited != nil {
		defaultCharset = inherited.DefaultCharset
		unsupportedDefault = plan.CloneEnumUnsupportedDefault(inherited.EnumUnsupportedDefault)
	} else {
		var err error
		defaultCharset, unsupportedDefault, err = enumTableDefault(ctx, stmt.Options)
		if err != nil {
			return nil, err
		}
	}
	createTable := &plan.CreateTable{
		IfNotExists: stmt.IfNotExists,
		Temporary:   stmt.Temporary,
		TableDef: &TableDef{
			Name:                   string(stmt.Table.ObjectName),
			DefaultCharset:         defaultCharset,
			EnumUnsupportedDefault: unsupportedDefault,
		},
	}

	if stmt.PartitionOption != nil {
		createTable.RawSQL = stmt.ReplaySQL()
		createTable.TableDef.FeatureFlag |= features.Partitioned
	}

	// get database name
	if len(stmt.Table.SchemaName) == 0 {
		createTable.Database = ctx.DefaultDatabase()
	} else {
		createTable.Database = string(stmt.Table.SchemaName)
	}

	if stmt.Temporary && stmt.PartitionOption != nil {
		return nil, moerr.NewPartitionNoTemporary(ctx.GetContext())
	}

	if sub, err := ctx.GetSubscriptionMeta(createTable.Database, nil); err != nil {
		return nil, err
	} else if sub != nil {
		return nil, moerr.NewInternalError(ctx.GetContext(), "cannot create table in subscription database")
	}

	// set tableDef
	var err error
	var asSelectCols []*ColDef
	var asSelectQuery *Query
	if stmt.IsAsSelect {
		if asSelectCols, asSelectQuery, err = genAsSelectCols(ctx, stmt.AsSource, isPrepareStmt); err != nil {
			return nil, err
		}
	}

	if err = buildTableDefs(stmt, ctx, createTable, asSelectCols, isPrepareStmt); err != nil {
		return nil, err
	}
	// The per-algorithm builders collect indexes in groups. Replay must keep
	// the catalog's logical order, including multi-table index roles, before
	// compile allocates the corresponding SchemaExtra.IndexTables IDs.
	if replay, ok := ctx.(interface{ PartitionIndexOrder() []*plan.IndexDef }); ok {
		if order := replay.PartitionIndexOrder(); order != nil {
			if err = orderPartitionCreateIndexes(ctx.GetContext(), stmt, createTable, order, stmt.PartitionOption == nil); err != nil {
				return nil, err
			}
		}
	}
	if inherited := stmt.InheritedTableDefault; inherited != nil && len(inherited.IndexNames) != 0 {
		for _, idx := range createTable.TableDef.Indexes {
			if name, ok := inherited.IndexNames[sqlcompat.ToLower(idx.IndexName)]; ok {
				idx.IndexName = name
			}
		}
	}

	v, ok := getAutoIncrementOffsetFromVariables(ctx)
	if ok {
		createTable.TableDef.AutoIncrOffset = v
	}

	// set option
	for _, option := range stmt.Options {
		switch opt := option.(type) {
		case *tree.TableOptionProperties:
			properties := make([]*plan.Property, len(opt.Preperties))
			for idx, property := range opt.Preperties {
				properties[idx] = &plan.Property{
					Key:   property.Key,
					Value: property.Value,
				}
			}
			createTable.TableDef.Defs = append(createTable.TableDef.Defs, &plan.TableDef_DefType{
				Def: &plan.TableDef_DefType_Properties{
					Properties: &plan.PropertiesDef{
						Properties: properties,
					},
				},
			})
		// todo confirm: option data store like this?
		case *tree.TableOptionComment:
			if err := validateTableComment(ctx.GetContext(), createTable.TableDef.Name, opt.Comment); err != nil {
				return nil, err
			}

			properties := []*plan.Property{
				{
					Key:   catalog.SystemRelAttr_Comment,
					Value: opt.Comment,
				},
			}
			createTable.TableDef.Defs = append(createTable.TableDef.Defs, &plan.TableDef_DefType{
				Def: &plan.TableDef_DefType_Properties{
					Properties: &plan.PropertiesDef{
						Properties: properties,
					},
				},
			})
		case *tree.TableOptionAutoIncrement:
			if opt.Value != 0 {
				createTable.TableDef.AutoIncrOffset = autoIncrementValueToOffset(opt.Value)
			}

		// these table options is not support in plan
		// case *tree.TableOptionEngine, *tree.TableOptionSecondaryEngine, *tree.TableOptionCharset,
		// 	*tree.TableOptionCollate, *tree.TableOptionAutoIncrement, *tree.TableOptionComment,
		// 	*tree.TableOptionAvgRowLength, *tree.TableOptionChecksum, *tree.TableOptionCompression,
		// 	*tree.TableOptionConnection, *tree.TableOptionPassword, *tree.TableOptionKeyBlockSize,
		// 	*tree.TableOptionMaxRows, *tree.TableOptionMinRows, *tree.TableOptionDelayKeyWrite,
		// 	*tree.TableOptionRowFormat, *tree.TableOptionStatsPersistent, *tree.TableOptionStatsAutoRecalc,
		// 	*tree.TableOptionPackKeys, *tree.TableOptionTablespace, *tree.TableOptionDataDirectory,
		// 	*tree.TableOptionIndexDirectory, *tree.TableOptionStorageMedia, *tree.TableOptionStatsSamplePages,
		// 	*tree.TableOptionUnion, *tree.TableOptionEncryption:
		// 	return nil, moerr.NewNotSupported("statement: '%v'", tree.String(stmt, dialect.MYSQL))
		case *tree.TableOptionAUTOEXTEND_SIZE, *tree.TableOptionAvgRowLength,
			*tree.TableOptionCharset, *tree.TableOptionChecksum, *tree.TableOptionCollate, *tree.TableOptionCompression,
			*tree.TableOptionConnection, *tree.TableOptionDataDirectory, *tree.TableOptionIndexDirectory,
			*tree.TableOptionDelayKeyWrite, *tree.TableOptionEncryption, *tree.TableOptionEngine, *tree.TableOptionEngineAttr,
			*tree.TableOptionKeyBlockSize, *tree.TableOptionMaxRows, *tree.TableOptionMinRows, *tree.TableOptionPackKeys,
			*tree.TableOptionPassword, *tree.TableOptionRowFormat, *tree.TableOptionStartTrans, *tree.TableOptionSecondaryEngineAttr,
			*tree.TableOptionStatsAutoRecalc, *tree.TableOptionStatsPersistent, *tree.TableOptionStatsSamplePages,
			*tree.TableOptionTablespace, *tree.TableOptionUnion:

		default:
			return nil, moerr.NewNotSupportedf(ctx.GetContext(), "statement: '%v'", tree.String(stmt, dialect.MYSQL))
		}
	}

	// After handleTableOptions, so begin the partitions processing depend on TableDef
	if stmt.IcebergParam != nil {
		if err := ensureIcebergTableSurfaceEnabled(ctx.GetContext(), "CREATE EXTERNAL TABLE ENGINE=ICEBERG"); err != nil {
			return nil, err
		}
		spec, err := sqliceberg.ParseTableMappingSpec(ctx.GetContext(), stmt.IcebergParam)
		if err != nil {
			return nil, err
		}
		properties := []*plan.Property{
			{
				Key:   catalog.SystemRelAttr_Kind,
				Value: catalog.SystemExternalRel,
			},
			{
				Key:   catalog.SystemRelAttr_CreateSQL,
				Value: sqliceberg.BuildCreateSQLEnvelope(spec.Mapping, spec.CatalogName),
			},
		}
		createTable.TableDef.TableType = catalog.SystemExternalRel
		createTable.TableDef.Defs = append(createTable.TableDef.Defs, &plan.TableDef_DefType{
			Def: &plan.TableDef_DefType_Properties{
				Properties: &plan.PropertiesDef{
					Properties: properties,
				},
			}})
	} else if stmt.MongoDBParam != nil {
		if err := ensureMongoDBTableSurfaceEnabled(ctx.GetContext()); err != nil {
			return nil, err
		}
		spec, err := sqlmongodb.ParseTableMappingSpec(ctx.GetContext(), stmt.MongoDBParam, stmt.Defs, createTable.TableDef)
		if err != nil {
			return nil, err
		}
		// FeatureFlag is durable, planner-owned catalog metadata. Unlike the
		// user-controlled rel_createsql payload of a generic external table, it
		// is a typed discriminator that cannot be injected through filepath JSON.
		createTable.TableDef.FeatureFlag |= features.MongoDBExternal
		properties := []*plan.Property{
			{Key: catalog.SystemRelAttr_Kind, Value: catalog.SystemExternalRel},
			{Key: catalog.SystemRelAttr_CreateSQL, Value: sqlmongodb.BuildCreateSQLEnvelope(spec.Mapping)},
		}
		createTable.TableDef.TableType = catalog.SystemExternalRel
		createTable.TableDef.Defs = append(createTable.TableDef.Defs, &plan.TableDef_DefType{
			Def: &plan.TableDef_DefType_Properties{
				Properties: &plan.PropertiesDef{Properties: properties},
			},
		})
	} else if stmt.DataStreamParam != nil {
		cfg, err := sqldatastream.ParseTableOptions(ctx.GetContext(), stmt.DataStreamParam)
		if err != nil {
			return nil, err
		}
		// Like MongoDB, the durable typed feature bit is the discriminator that
		// cannot be injected through the user-controlled rel_createsql JSON of a
		// generic external table.
		createTable.TableDef.FeatureFlag |= features.DataStreamExternal
		properties := []*plan.Property{
			{Key: catalog.SystemRelAttr_Kind, Value: catalog.SystemExternalRel},
			{Key: catalog.SystemRelAttr_CreateSQL, Value: sqldatastream.BuildCreateSQLEnvelope(cfg)},
		}
		createTable.TableDef.TableType = catalog.SystemExternalRel
		createTable.TableDef.Defs = append(createTable.TableDef.Defs, &plan.TableDef_DefType{
			Def: &plan.TableDef_DefType_Properties{
				Properties: &plan.PropertiesDef{Properties: properties},
			},
		})
	} else if stmt.ForeignParam != nil {
		cfg, err := foreignext.ParseTableOptions(ctx.GetContext(), stmt.ForeignParam)
		if err != nil {
			return nil, err
		}
		// Validate the JSON shape of an inline config without dialing (the
		// session-variable fallback is resolved at scan time, so there is
		// nothing to validate here for it).
		if cfg.ConfigJSON != "" {
			if err := foreigntvf.ValidateConfig(ctx.GetContext(), foreigntvf.Kind(cfg.Kind), cfg.ConfigJSON); err != nil {
				return nil, err
			}
		}
		// Like MongoDB/datastream, the durable typed feature bit is the
		// discriminator that cannot be injected through the user-controlled
		// rel_createsql JSON of a generic external table.
		createTable.TableDef.FeatureFlag |= features.ForeignExternal
		properties := []*plan.Property{
			{Key: catalog.SystemRelAttr_Kind, Value: catalog.SystemExternalRel},
			{Key: catalog.SystemRelAttr_CreateSQL, Value: foreignext.BuildCreateSQLEnvelope(cfg)},
		}
		createTable.TableDef.TableType = catalog.SystemExternalRel
		createTable.TableDef.Defs = append(createTable.TableDef.Defs, &plan.TableDef_DefType{
			Def: &plan.TableDef_DefType_Properties{
				Properties: &plan.PropertiesDef{Properties: properties},
			},
		})
	} else if stmt.KafkaParam != nil {
		cfg, err := sqlkafka.ParseTableOptions(ctx.GetContext(), stmt.KafkaParam)
		if err != nil {
			return nil, err
		}
		// The consumer group carries the committed-offset exactly-once
		// bookmark; default it per table so it is stable across sessions and
		// persisted concretely in the envelope.
		if cfg.Group == "" {
			cfg.Group = sqlkafka.DefaultGroup(createTable.Database, createTable.TableDef.Name)
		}
		// Like MongoDB/datastream/foreign, the durable typed feature bit is
		// the discriminator that cannot be injected through the
		// user-controlled rel_createsql JSON of a generic external table.
		createTable.TableDef.FeatureFlag |= features.KafkaExternal
		properties := []*plan.Property{
			{Key: catalog.SystemRelAttr_Kind, Value: catalog.SystemExternalRel},
			{Key: catalog.SystemRelAttr_CreateSQL, Value: sqlkafka.BuildCreateSQLEnvelope(cfg)},
		}
		createTable.TableDef.TableType = catalog.SystemExternalRel
		createTable.TableDef.Defs = append(createTable.TableDef.Defs, &plan.TableDef_DefType{
			Def: &plan.TableDef_DefType_Properties{
				Properties: &plan.PropertiesDef{Properties: properties},
			},
		})
	} else if stmt.Param != nil {
		for i := 0; i < len(stmt.Param.Option); i += 2 {
			switch strings.ToLower(stmt.Param.Option[i]) {
			case "endpoint", "region", "access_key_id", "secret_access_key", "bucket", "filepath", "compression", "format", "jsondata", "provider", "role_arn", "external_id", "hive_partitioning", "hive_partition_columns", JSONBinaryOptionKey, ExternalWriteFilePatternKey, CSVCommentKey:
			default:
				return nil, moerr.NewBadConfigf(ctx.GetContext(), "the keyword '%s' is not support", strings.ToLower(stmt.Param.Option[i]))
			}
		}

		if err := initJSONBinaryOption(stmt.Param); err != nil {
			return nil, err
		}
		if err := validateWriteFilePattern(ctx.GetContext(), stmt.Param, createTable.TableDef); err != nil {
			return nil, err
		}

		if err := validateAndSetHivePartitionOptions(ctx.GetContext(), ctx.GetProcess(), stmt, createTable); err != nil {
			return nil, err
		}

		if err := InitNullMap(stmt.Param, ctx); err != nil {
			return nil, err
		}
		json_byte, err := json.Marshal(stmt.Param)
		if err != nil {
			return nil, err
		}
		properties := []*plan.Property{
			{
				Key:   catalog.SystemRelAttr_Kind,
				Value: catalog.SystemExternalRel,
			},
			{
				Key:   catalog.SystemRelAttr_CreateSQL,
				Value: string(json_byte),
			},
		}
		createTable.TableDef.TableType = catalog.SystemExternalRel
		createTable.TableDef.Defs = append(createTable.TableDef.Defs, &plan.TableDef_DefType{
			Def: &plan.TableDef_DefType_Properties{
				Properties: &plan.PropertiesDef{
					Properties: properties,
				},
			}})
	} else {
		kind := catalog.SystemOrdinaryRel
		if stmt.IsClusterTable {
			kind = catalog.SystemClusterRel
		}
		// when create hidden talbe(like: auto_incr_table, index_table)， we set relKind to empty
		if catalog.IsHiddenTable(createTable.TableDef.Name) {
			kind = ""
		}
		createSQL, err := createTableSQLForCatalog(ctx, stmt, createTable)
		if err != nil {
			return nil, err
		}
		if stmt.PartitionOption != nil && len(stmt.InheritedGenerated) > 0 {
			// Physical CREATE reparses RawSQL without inherited options. Give
			// it the same bound declarations as the catalog, after recovery
			// of any legacy generated-column placeholders.
			createTable.RawSQL = createSQL
		}
		properties := []*plan.Property{
			{
				Key:   catalog.SystemRelAttr_Kind,
				Value: kind,
			},
			{
				Key:   catalog.SystemRelAttr_CreateSQL,
				Value: createSQL,
			},
		}
		createTable.TableDef.Defs = append(createTable.TableDef.Defs, &plan.TableDef_DefType{
			Def: &plan.TableDef_DefType_Properties{
				Properties: &plan.PropertiesDef{
					Properties: properties,
				},
			}})
	}

	builder := NewQueryBuilder(plan.Query_SELECT, ctx, false, false)
	bindContext := NewBindContext(builder, nil)

	// set partition(unsupport now)
	if stmt.PartitionOption != nil {
		// Foreign keys are not yet supported in conjunction with partitioning
		// see: https://dev.mysql.com/doc/relnotes/mysql/8.0/en/news-8-0-14.html
		if len(createTable.TableDef.Fkeys) > 0 || len(createTable.FksReferToMe) > 0 {
			return nil, moerr.NewErrForeignKeyOnPartitioned(ctx.GetContext())
		}

		nodeID := builder.appendNode(&plan.Node{
			NodeType:    plan.Node_TABLE_SCAN,
			Stats:       nil,
			ObjRef:      nil,
			TableDef:    createTable.TableDef,
			BindingTags: []int32{builder.genNewBindTag()},
		}, bindContext)

		err = builder.addBinding(nodeID, tree.AliasClause{}, bindContext)
		if err != nil {
			return nil, err
		}

		partitionBinder := NewPartitionBinder(builder, bindContext)
		createTable.TableDef.Partition, err = partitionBinder.buildPartitionDefs(ctx.GetContext(), stmt.PartitionOption)
		if err != nil {
			return nil, err
		}
	}

	if stmt.Temporary {
		catalog.MarkTableDefTemporary(createTable.TableDef)
	}
	if !isPrepareStmt {
		asSelectQuery = nil
	}

	return &Plan{
		Plan: &plan.Plan_Ddl{
			Ddl: &plan.DataDefinition{
				DdlType: plan.DataDefinition_CREATE_TABLE,
				Query:   asSelectQuery,
				Definition: &plan.DataDefinition_CreateTable{
					CreateTable: createTable,
				},
			},
		},
	}, nil
}

func getCreateColumnType(ctx context.Context, stmt *tree.CreateTable, col *tree.ColumnTableDef, fallback enumDDLDefault) (Type, error) {
	source, ok := stmt.InheritedEnumSetTypes[sqlcompat.ToLower(col.Name.ColName())]
	if !ok {
		return getDDLColumnType(ctx, col, fallback)
	}
	decl, ok := col.Type.(*tree.T)
	if isSetPlanType(&source) {
		if !ok || decl.InternalType.Oid != uint32(defines.MYSQL_TYPE_SET) {
			return Type{}, moerr.NewInternalErrorf(ctx, "unexpected type for inherited SET column %q", col.Name.ColName())
		}
		if !slices.Equal(strings.Split(source.Enumvalues, ","), decl.InternalType.EnumValues) {
			return Type{}, moerr.NewInternalErrorf(ctx, "member mismatch for inherited SET column %q", col.Name.ColName())
		}
		return Type{Id: source.Id, Enumvalues: source.Enumvalues, EnumCollation: source.EnumCollation}, nil
	}
	if !ok || decl.InternalType.Oid != uint32(defines.MYSQL_TYPE_ENUM) {
		return Type{}, moerr.NewInternalErrorf(ctx, "unexpected type for inherited ENUM column %q", col.Name.ColName())
	}
	members, err := types.DecodeEnumMembers(source.Enumvalues, source.EnumEncoding)
	if err != nil {
		return Type{}, err
	}
	if !slices.Equal(members, decl.InternalType.EnumValues) {
		return Type{}, moerr.NewInternalErrorf(ctx, "member mismatch for inherited ENUM column %q", col.Name.ColName())
	}
	if err := types.ValidateEnumCollation(source.EnumCollation); err != nil {
		return Type{}, err
	}
	return Type{Id: source.Id, Enumvalues: source.Enumvalues, EnumEncoding: source.EnumEncoding, EnumCollation: source.EnumCollation}, nil
}

// MySQL BOOL and BOOLEAN declarations are signed TINYINT(1) aliases.
// Resolve at the column DDL boundary only. Boolean expressions and existing
// catalog types must keep their native representation.
func mysqlBooleanColumn(ctx CompilerContext, col *tree.ColumnTableDef) (Type, bool) {
	decl, ok := col.Type.(*tree.T)
	if !ok || decl.InternalType.Oid != uint32(defines.MYSQL_TYPE_BOOL) {
		return Type{}, false
	}
	name := decl.InternalType.FamilyString
	if !strings.EqualFold(name, "bool") && !strings.EqualFold(name, "boolean") {
		return Type{}, false
	}
	mode, ok := ctx.(interface{ MySQLDDLCompat() bool })
	if !ok || !mode.MySQLDDLCompat() {
		return Type{}, false
	}
	// Generated expressions retain their native output type so that SHOW
	// replay and ALTER COPY can rebind inherited boolean predicates.
	for _, attr := range col.Attributes {
		if _, generated := attr.(*tree.AttributeGeneratedAlways); generated {
			return Type{}, false
		}
	}
	if defines.IsInternalExecutor(ctx.GetContext()) {
		return Type{}, false
	}
	proc := ctx.GetProcess()
	if proc == nil || proc.Base == nil || proc.GetSessionInfo().MatrixOneNativeMode {
		return Type{}, false
	}
	return Type{Id: int32(types.T_int8), Width: 1, Scale: -1}, true
}

func buildTableDefs(stmt *tree.CreateTable, ctx CompilerContext, createTable *plan.CreateTable, asSelectCols []*ColDef, isPrepareStmt bool) error {
	// all below fields' key is lower case
	var primaryKeys []string
	var specialSelectOverride bool
	colMap := make(map[string]*ColDef)
	defaultMap := make(map[string]string)
	uniqueIndexInfos := make([]*tree.UniqueIndex, 0)
	fullTextIndexInfos := make([]*tree.FullTextIndex, 0)
	secondaryIndexInfos := make([]*tree.Index, 0)
	fkDatasOfFKSelfRefer := make([]*FkData, 0)
	dedupFkName := make(UnorderedSet[string])
	type pendingCheckDef struct {
		name       string
		expr       tree.Expr
		columnName string
		enforced   bool
	}
	pendingChecks := make([]pendingCheckDef, 0)

	if stmt.Param != nil || stmt.IcebergParam != nil || stmt.MongoDBParam != nil {
		if err := rejectExternalTableInlineIndexes(ctx.GetContext(), stmt); err != nil {
			return err
		}
	}

	fallback, fallbackErr := enumDefaultForTable(ctx, createTable.TableDef)
	if fallbackErr != nil {
		return fallbackErr
	}
	stmt, lowerKeys := lowerIndexColumns(stmt)
	// Pre-scan all column definitions so that generated columns can reference
	// base columns defined later in the CREATE TABLE statement (forward reference).
	var allColDefs []*ColDef
	var isGeneratedCol []bool
	for _, item := range stmt.Defs {
		if def, ok := item.(*tree.ColumnTableDef); ok {
			cType, err := getCreateColumnType(ctx.GetContext(), stmt, def, fallback)
			if alias, ok := mysqlBooleanColumn(ctx, def); ok {
				cType = alias
			}
			if err != nil {
				return err
			}
			if err := applyColumnAttributesToType(ctx.GetContext(), &cType, def.Attributes); err != nil {
				return err
			}
			// Keep CREATE's historical acceptance of other charset declarations.
			// Preserve the supported pair so SHOW CREATE and ALTER COPY round trip.
			applyColumnCharset(&cType, def.Attributes)
			if inherited := stmt.InheritedTableDefault; inherited != nil && inherited.LegacyTextColumns[def.Name.ColName()] &&
				columnCollationAttribute(def.Attributes) == "utf8mb4_unicode_ci" {
				cType.EnumEncoding = types.EnumCollationLegacy
			}
			isGen := false
			for _, attr := range def.Attributes {
				switch attr.(type) {
				case *tree.AttributeGeneratedAlways:
					isGen = true
				case *tree.AttributeAutoIncrement:
					cType.AutoIncr = true
				}
			}
			allColDefs = append(allColDefs, &ColDef{Name: def.Name.ColName(), Typ: cType})
			isGeneratedCol = append(isGeneratedCol, isGen)
		}
	}

	genColIdx := 0 // tracks the current column's position in allColDefs
	for _, item := range stmt.Defs {
		switch def := item.(type) {
		case *tree.ColumnTableDef:
			colType := allColDefs[genColIdx].Typ
			var err error
			if colType.Id == int32(types.T_char) || colType.Id == int32(types.T_varchar) ||
				colType.Id == int32(types.T_binary) || colType.Id == int32(types.T_varbinary) {
				if colType.GetWidth() > types.MaxStringSize {
					return moerr.NewInvalidInputf(ctx.GetContext(), "string width (%d) is too long", colType.GetWidth())
				}
			}
			if colType.Id == int32(types.T_array_float32) || colType.Id == int32(types.T_array_float64) {
				if colType.GetWidth() > types.MaxArrayDimension {
					return moerr.NewInvalidInputf(ctx.GetContext(), "vector width (%d) is too long", colType.GetWidth())
				}
			}
			if colType.Id == int32(types.T_bit) {
				if colType.Width == 0 {
					colType.Width = 1
				}
				if colType.Width > types.MaxBitLen {
					return moerr.NewInvalidInputf(ctx.GetContext(), "bit width (%d) is too long (max = %d) ", colType.GetWidth(), types.MaxBitLen)
				}
			}
			var pks []string
			var comment string
			var auto_incr bool
			var isGenerated bool
			colName := def.Name.ColName()
			// only used in error message and ColDef.OriginName
			colNameOrigin := def.Name.ColNameOrigin()
			// __mo_filepath / __mo_query are the synthetic hidden columns of
			// external scans and are hidden BY NAME in star expansion and the
			// external readers; a real column with either name would silently
			// disappear from SELECT * or shadow the synthetic value.
			if catalog.IsReservedExternalColName(colName) {
				return moerr.NewInvalidInputf(ctx.GetContext(),
					"column name %s is reserved for external table scans", colNameOrigin)
			}
			for _, attr := range def.Attributes {
				switch attribute := attr.(type) {
				case *tree.AttributeCheckConstraint:
					if err := rejectWindowFunction(ctx, attribute.Expr); err != nil {
						return err
					}
				case *tree.AttributeGeneratedAlways:
					isGenerated = true
				case *tree.AttributePrimaryKey, *tree.AttributeKey:
					if colType.GetId() == int32(types.T_blob) {
						return moerr.NewNotSupported(ctx.GetContext(), "blob type in primary key")
					}
					if colType.GetId() == int32(types.T_text) {
						return moerr.NewNotSupported(ctx.GetContext(), "text type in primary key")
					}
					if colType.GetId() == int32(types.T_datalink) {
						return moerr.NewNotSupported(ctx.GetContext(), "datalink type in primary key")
					}
					if colType.GetId() == int32(types.T_json) {
						return moerr.NewNotSupported(ctx.GetContext(), fmt.Sprintf("JSON column '%s' cannot be in primary key", colNameOrigin))
					}
					if types.T(colType.GetId()).IsArrayRelate() {
						return moerr.NewNotSupported(ctx.GetContext(), fmt.Sprintf("VECTOR column '%s' cannot be in primary key", colNameOrigin))
					}
					if isEnumPlanType(&colType) {
						return moerr.NewNotSupported(ctx.GetContext(), fmt.Sprintf("ENUM column '%s' cannot be in primary key", colNameOrigin))
					}
					if isSetPlanType(&colType) {
						return moerr.NewNotSupported(ctx.GetContext(), fmt.Sprintf("SET column '%s' cannot be in primary key", colNameOrigin))

					}
					if isGeometryPlanType(&colType) {
						return moerr.NewNotSupported(ctx.GetContext(), fmt.Sprintf("GEOMETRY column '%s' cannot be in primary key", colNameOrigin))
					}
					pks = append(pks, colName)
				case *tree.AttributeComment:
					comment = attribute.CMT.String()
					if getNumOfCharacters(comment) > maxLengthOfColumnComment {
						return moerr.NewInvalidInputf(ctx.GetContext(), "comment for column '%s' is too long", colNameOrigin)
					}
				case *tree.AttributeAutoIncrement:
					auto_incr = true
					if !types.T(colType.GetId()).IsInteger() {
						return moerr.NewNotSupported(ctx.GetContext(), "the auto_incr column is only support integer type now")
					}
				case *tree.AttributeUnique, *tree.AttributeUniqueKey:
					if isSetPlanType(&colType) {
						return moerr.NewNotSupported(ctx.GetContext(), fmt.Sprintf("SET column '%s' cannot be in unique index", colNameOrigin))

					}
					if isGeometryPlanType(&colType) {
						return moerr.NewNotSupported(ctx.GetContext(), fmt.Sprintf("GEOMETRY column '%s' cannot be in unique index", colNameOrigin))
					}
					uniqueIndexInfos = append(uniqueIndexInfos, &tree.UniqueIndex{
						KeyParts: []*tree.KeyPart{{ColName: def.Name}},
						Name:     colName,
					})
				}
			}
			if len(pks) > 0 {
				if len(primaryKeys) > 0 {
					return moerr.NewInvalidInput(ctx.GetContext(), "more than one primary key defined")
				}
				primaryKeys = pks
			}

			var defaultValue *plan.Default
			var onUpdateExpr *plan.OnUpdate
			var generatedCol *plan.GeneratedCol

			if isGenerated {
				// Build generated column expression using the full column list
				// so that base columns defined later can be referenced (forward reference).
				generatedCol, err = buildGeneratedExpr(def, colType, allColDefs, ctx.GetContext(), stmt.InheritedGenerated)
				if err != nil {
					return err
				}
				// Self-reference is still invalid even though base-column forward references are allowed.
				if exprReferencesColumn(generatedCol.Expr, colName, allColDefs) {
					return moerr.NewInvalidInputf(ctx.GetContext(), "generated column '%s' cannot refer to itself", colNameOrigin)
				}
				// Validate: no forward reference to generated columns defined later
				if err := validateNoForwardGenRef(ctx.GetContext(), generatedCol.Expr, genColIdx, allColDefs, isGeneratedCol); err != nil {
					return err
				}
				// Generated columns preserve declared nullability but use no default expr for storage layer compatibility
				defaultValue = &plan.Default{
					NullAbility:  getColumnNullAbility(def),
					Expr:         nil,
					OriginString: "",
				}
			} else {
				// Inherited types come from a stored definition or an ALTER target
				// that the outer planner has already validated.
				key := sqlcompat.ToLower(colName)
				var invalidLiteralDefault bool
				if bound := stmt.InheritedDefaults[key]; bound != nil {
					// Rebinding the displayed SQL can change a released folded
					// value into a session-dependent expression.
					defaultValue = DeepCopyDefault(bound)
				} else {
					_, inherited := stmt.InheritedEnumSetTypes[key]
					defaultValue, err = buildDefaultExprForColumn(def, colType, ctx.GetProcess(), !inherited, &invalidLiteralDefault)
				}
				if err != nil && invalidLiteralDefault {
					deferDefault := stmt.IfNotExists || isPrepareStmt || createTable.InvalidDefaultColumn != ""
					if !deferDefault {
						// Earlier duplicate domains must be diagnosed before this
						// default, using the executing session's mode and diagnostics.
						for _, previous := range allColDefs[:genColIdx] {
							scanErr := WalkEnumSetDuplicates(previous.Typ, ctx.GetProcess().GetQueryContextError, func(string) (bool, error) {
								deferDefault = true
								return true, nil
							})
							if scanErr != nil {
								return scanErr
							}
							if deferDefault {
								break
							}
						}
					}
					if deferDefault {
						// The execution gate handles existence and ordered diagnostics.
						// The placeholder is never persisted when creation proceeds.
						if createTable.InvalidDefaultColumn == "" {
							createTable.InvalidDefaultColumn = colNameOrigin
						}
						placeholder := makePlan2NullConstExprWithType()
						placeholder.Typ = colType
						defaultValue = &plan.Default{
							NullAbility:  getColumnNullAbility(def),
							Expr:         placeholder,
							OriginString: "NULL",
						}
						err = nil
					}
				}
				if err != nil {
					return err
				}
				if auto_incr && defaultValue.Expr != nil {
					return moerr.NewInvalidInputf(ctx.GetContext(), "invalid default value for '%s'", colNameOrigin)
				}

				onUpdateExpr, err = buildOnUpdate(def, colType, ctx.GetProcess())
				if err != nil {
					return err
				}
			}

			if !checkTableColumnNameValid(colName) {
				return moerr.NewInvalidInputf(ctx.GetContext(), "table column name '%s' is illegal and conflicts with internal keyword", colNameOrigin)
			}

			colType.AutoIncr = auto_incr
			col := &ColDef{
				Name:         colName,
				OriginName:   colNameOrigin,
				Alg:          plan.CompressType_Lz4,
				Typ:          colType,
				Default:      defaultValue,
				OnUpdate:     onUpdateExpr,
				Comment:      comment,
				GeneratedCol: generatedCol,
				Hidden:       lowerKeys[colName],
			}
			// if same name col in asSelectCols, overwrite it; add into colMap && createTable.TableDef.Cols later
			if idx := slices.IndexFunc(asSelectCols, func(c *ColDef) bool { return c.Name == col.Name }); idx != -1 {
				if isEnumOrSetPlanType(&col.Typ) {
					specialSelectOverride = true
				}
				asSelectCols[idx] = col
			} else {
				colMap[colName] = col
				createTable.TableDef.Cols = append(createTable.TableDef.Cols, col)

				// get default val from ast node
				attrIdx := slices.IndexFunc(def.Attributes, func(a tree.ColumnAttribute) bool {
					_, ok := a.(*tree.AttributeDefault)
					return ok
				})
				if attrIdx != -1 {
					if isEnumOrSetPlanType(&colType) {
						// Numeric ENUM/SET defaults are normalized to the selected value.
						// CTAS must use the same value as a later omitted-value INSERT.
						defaultMap[colName] = defaultValue.OriginString
					} else {
						defaultAttr := def.Attributes[attrIdx].(*tree.AttributeDefault)
						fmtCtx := tree.NewFmtCtx(dialect.MYSQL, tree.WithQuoteString(true))
						defaultAttr.Format(fmtCtx)
						// defaultAttr.Format start with "default ", trim first 8 chars
						defaultMap[colName] = fmtCtx.String()[8:]
					}
				} else {
					defaultMap[colName] = "NULL"
				}
			}
			for _, attr := range def.Attributes {
				check, ok := attr.(*tree.AttributeCheckConstraint)
				if !ok {
					continue
				}
				if stmt.Param != nil || stmt.IcebergParam != nil || stmt.MongoDBParam != nil {
					return moerr.NewNotSupported(
						ctx.GetContext(),
						"CHECK constraints on external tables",
					)
				}
				pendingChecks = append(pendingChecks, pendingCheckDef{
					name:       check.Name,
					expr:       check.Expr,
					columnName: colName,
					enforced:   check.Enforced,
				})
			}
			genColIdx++
		case *tree.PrimaryKeyIndex:
			if len(primaryKeys) > 0 {
				return moerr.NewInvalidInput(ctx.GetContext(), "more than one primary key defined")
			}
			pksMap := map[string]bool{}
			for _, key := range def.KeyParts {
				name := key.ColName.ColName() // name of primary key column
				if _, ok := pksMap[name]; ok {
					return moerr.NewInvalidInputf(ctx.GetContext(), "duplicate column name '%s' in primary key", key.ColName.ColNameOrigin())
				}

				if col, ok := colMap[name]; ok {
					if err := checkIndexColumnSupportability(ctx.GetContext(), col, key, "primary"); err != nil {
						return err
					}
				}

				primaryKeys = append(primaryKeys, name)
				pksMap[name] = true
			}
		case *tree.Index:
			err := checkIndexKeypartSupportability(ctx.GetContext(), def.KeyParts)
			if err != nil {
				return err
			}
			if err = checkSpatialIndexColumnSupport(ctx, def, colMap); err != nil {
				return err
			}

			secondaryIndexInfos = append(secondaryIndexInfos, def)
			for _, key := range def.KeyParts {
				name := key.ColName.ColName()

				if col, ok := colMap[name]; ok {
					if err := checkIndexColumnSupportability(ctx.GetContext(), col, key, indexColumnCheckKind(def.KeyType)); err != nil {
						return err
					}
				}
			}
		case *tree.UniqueIndex:
			err := checkIndexKeypartSupportability(ctx.GetContext(), def.KeyParts)
			if err != nil {
				return err
			}

			uniqueIndexInfos = append(uniqueIndexInfos, def)
			for _, key := range def.KeyParts {
				name := key.ColName.ColName()

				if col, ok := colMap[name]; ok {
					if err := checkIndexColumnSupportability(ctx.GetContext(), col, key, "unique"); err != nil {
						return err
					}
				}
			}
		case *tree.FullTextIndex:
			err := checkIndexKeypartSupportability(ctx.GetContext(), def.KeyParts)
			if err != nil {
				return err
			}

			fullTextIndexInfos = append(fullTextIndexInfos, def)
			for _, key := range def.KeyParts {
				name := key.ColName.ColName()
				if col, ok := colMap[name]; ok {
					if col.Typ.Id == int32(types.T_blob) {
						return moerr.NewNotSupported(ctx.GetContext(), fmt.Sprintf("BLOB column '%s' cannot be in index", key.ColName.ColNameOrigin()))
					}
				}
			}
		case *tree.ForeignKey:
			if createTable.Temporary {
				return moerr.NewNotSupported(ctx.GetContext(), "add foreign key for temporary table")
			}
			if len(asSelectCols) != 0 {
				return moerr.NewNYI(ctx.GetContext(), "add foreign key in create table ... as select statement")
			}
			if IsFkBannedDatabase(createTable.Database) {
				return moerr.NewInternalErrorf(ctx.GetContext(), "can not create foreign keys in %s", createTable.Database)
			}
			err := adjustConstraintName(ctx.GetContext(), def)
			if err != nil {
				return err
			}
			fkData, err := getForeignKeyData(ctx, createTable.Database, createTable.TableDef, def)
			if err != nil {
				return err
			}

			if def.ConstraintSymbol != fkData.Def.Name {
				return moerr.NewInternalErrorf(ctx.GetContext(), "different fk name %s %s", def.ConstraintSymbol, fkData.Def.Name)
			}

			// dedup
			if dedupFkName.Find(fkData.Def.Name) {
				return moerr.NewInternalErrorf(ctx.GetContext(), "duplicate fk name %s", fkData.Def.Name)
			}
			dedupFkName.Insert(fkData.Def.Name)

			// only setups foreign key without forward reference
			if !fkData.ForwardRefer {
				createTable.FkDbs = append(createTable.FkDbs, fkData.ParentDbName)
				createTable.FkTables = append(createTable.FkTables, fkData.ParentTableName)
				createTable.FkCols = append(createTable.FkCols, fkData.Cols)
				createTable.TableDef.Fkeys = append(createTable.TableDef.Fkeys, fkData.Def)
			}

			createTable.UpdateFkSqls = append(createTable.UpdateFkSqls, fkData.UpdateSql)

			// save self reference foreign keys
			if fkData.IsSelfRefer {
				fkDatasOfFKSelfRefer = append(fkDatasOfFKSelfRefer, fkData)
			}
		case *tree.CheckIndex:
			if err := rejectWindowFunction(ctx, def.Expr); err != nil {
				return err
			}
			if stmt.Param != nil || stmt.IcebergParam != nil || stmt.MongoDBParam != nil {
				return moerr.NewNotSupported(
					ctx.GetContext(),
					"CHECK constraints on external tables",
				)
			}
			pendingChecks = append(pendingChecks, pendingCheckDef{
				name:     def.ConstraintSymbol,
				expr:     def.Expr,
				enforced: def.Enforced,
			})
		default:
			return moerr.NewNYIf(ctx.GetContext(), "table def: '%v'", def)
		}
	}

	if stmt.IsAsSelect {
		if specialSelectOverride {
			createTable.SpecialSelectStart = uint32(len(createTable.TableDef.Cols)) + 1
		}
		// add as select cols
		for _, col := range asSelectCols {
			colMap[col.Name] = col
			createTable.TableDef.Cols = append(createTable.TableDef.Cols, col)
		}

		// insert into new_table select default_val1, default_val2, ..., * from (select clause);
		var insertSqlBuilder strings.Builder
		insertSqlBuilder.WriteString("insert into ")
		targetFmtCtx := tree.NewFmtCtx(dialect.MYSQL, tree.WithQuoteIdentifier())
		targetFmtCtx.WriteIdentifier(tree.Identifier(createTable.Database))
		targetFmtCtx.WriteByte('.')
		targetFmtCtx.WriteIdentifier(tree.Identifier(createTable.TableDef.Name))
		insertSqlBuilder.WriteString(targetFmtCtx.String())
		insertSqlBuilder.WriteString(" select ")

		cols := createTable.TableDef.Cols
		firstCol := true
		for i := range cols {
			// insert default values if col[i] only in create clause
			if !slices.ContainsFunc(asSelectCols, func(c *ColDef) bool { return c.Name == cols[i].Name }) {
				if !firstCol {
					insertSqlBuilder.WriteString(", ")
				}
				insertSqlBuilder.WriteString(defaultMap[cols[i].Name])
				firstCol = false
			}
		}
		if !firstCol {
			insertSqlBuilder.WriteString(", ")
		}
		// add all cols from select clause
		insertSqlBuilder.WriteString("*")

		// from
		// The generated INSERT ... SELECT is re-parsed by the internal SQL
		// executor, which always parses in DEFAULT sql_mode (parsers.Parse
		// passes an empty mode) regardless of the session's mode. So string
		// literals here must be default-escaped: a backslash stored literally
		// under a NO_BACKSLASH_ESCAPES session is emitted doubled and the
		// default-mode reparse reduces it back to the original literal. Do
		// NOT make this formatting session-mode-aware unless the internal
		// executor's parse becomes session-mode-aware too (#24823).
		fmtCtx := tree.NewFmtCtx(
			dialect.MYSQL,
			tree.WithQuoteString(true),
			tree.WithQuoteIdentifier(),
		)
		stmt.AsSource.Format(fmtCtx)
		insertSqlBuilder.WriteString(fmt.Sprintf(" from (%s) as __mo_ctas_source", restoreIntervalSyntaxForCTAS(fmtCtx.String())))

		createTable.CreateAsSelectSql = insertSqlBuilder.String()
	}

	for _, check := range pendingChecks {
		columnPos := -1
		if check.columnName != "" {
			columnPos = slices.IndexFunc(
				createTable.TableDef.Cols,
				func(col *ColDef) bool { return col.Name == check.columnName },
			)
			if columnPos == -1 {
				return moerr.NewInternalErrorf(
					ctx.GetContext(),
					"column check constraint references missing column '%s'",
					check.columnName,
				)
			}
		}
		if err := appendCheckDef(ctx, createTable.TableDef, check.name, check.expr, columnPos, stmt.InheritedChecks, check.enforced); err != nil {
			return err
		}
	}

	// table must have one visible column
	if len(createTable.TableDef.Cols) == 0 {
		return moerr.NewTableMustHaveVisibleColumn(ctx.GetContext())
	}

	// add cluster table attribute
	if stmt.IsClusterTable {
		internal := defines.IsInternalExecutor(ctx.GetContext())
		_, has := colMap[util.GetClusterTableAttributeName()]
		if has && !internal {
			return moerr.NewInvalidInput(ctx.GetContext(), "the attribute account_id in the cluster table can not be defined directly by the user")
		}
		if !has {
			colType, err := getTypeFromAst(ctx.GetContext(), util.GetClusterTableAttributeType())
			if err != nil {
				return err
			}
			colDef := &ColDef{
				Name:    util.GetClusterTableAttributeName(),
				Alg:     plan.CompressType_Lz4,
				Typ:     colType,
				NotNull: true,
				Default: &plan.Default{
					Expr: &Expr{
						Expr: &plan.Expr_Lit{
							Lit: &Const{
								Isnull: false,
								Value:  &plan.Literal_U32Val{U32Val: catalog.System_Account},
							},
						},
						Typ: plan.Type{
							Id:          colType.Id,
							NotNullable: true,
						},
					},
					NullAbility: false,
				},
				Comment: "the account_id added by the mo",
			}
			colMap[util.GetClusterTableAttributeName()] = colDef
			createTable.TableDef.Cols = append(createTable.TableDef.Cols, colDef)
		}
	}

	pkeyName := ""
	// If the primary key is explicitly defined in the ddl statement
	if len(primaryKeys) > 0 {
		for _, primaryKey := range primaryKeys {
			if _, ok := colMap[primaryKey]; !ok {
				return moerr.NewInvalidInputf(ctx.GetContext(), "column '%s' doesn't exist in table", primaryKey)
			}
			// Reject VIRTUAL generated columns in PRIMARY KEY
			col := colMap[primaryKey]
			if col.GeneratedCol != nil && !col.GeneratedCol.IsStored {
				return moerr.NewNotSupported(ctx.GetContext(),
					fmt.Sprintf("defining a virtual generated column '%s' as primary key", col.OriginName))
			}
		}
		if len(primaryKeys) == 1 {
			pkeyName = primaryKeys[0]
			for _, col := range createTable.TableDef.Cols {
				if col.Name == pkeyName {
					col.Primary = true
					createTable.TableDef.Pkey = &PrimaryKeyDef{
						Names:       primaryKeys,
						PkeyColName: pkeyName,
					}
					break
				}
			}
		} else {
			// pkeyName = util.BuildCompositePrimaryKeyColumnName(primaryKeys)
			pkeyName = catalog.CPrimaryKeyColName
			colDef := MakeHiddenColDefByName(pkeyName)
			colDef.Primary = true
			createTable.TableDef.Cols = append(createTable.TableDef.Cols, colDef)
			colMap[pkeyName] = colDef

			pkeyDef := &PrimaryKeyDef{
				Names:       primaryKeys,
				PkeyColName: pkeyName,
				CompPkeyCol: colDef,
			}
			createTable.TableDef.Pkey = pkeyDef
		}
		for _, primaryKey := range primaryKeys {
			colMap[primaryKey].Default.NullAbility = false
			colMap[primaryKey].NotNull = true
		}
	} else {
		// If table does not have a explicit primary key in the ddl statement, a new hidden primary key column will be add,
		// which will not be sorted or used for any other purpose, but will only be used to add
		// locks to the Lock operator in pessimistic transaction mode.
		if !createTable.IsSystemExternalRel() {
			pkeyName = catalog.FakePrimaryKeyColName
			colDef := &ColDef{
				ColId:  uint64(len(createTable.TableDef.Cols)),
				Name:   pkeyName,
				Hidden: true,
				Typ: Type{
					Id:       int32(types.T_uint64),
					AutoIncr: true,
				},
				Default: &plan.Default{
					NullAbility:  false,
					Expr:         nil,
					OriginString: "",
				},
				NotNull: true,
				Primary: true,
			}

			createTable.TableDef.Cols = append(createTable.TableDef.Cols, colDef)
			colMap[pkeyName] = colDef

			createTable.TableDef.Pkey = &PrimaryKeyDef{
				Names:       []string{pkeyName},
				PkeyColName: pkeyName,
			}

			idx := len(createTable.TableDef.Cols) - 1
			// FIXME: due to the special treatment of insert and update for composite primary key, cluster-by, the
			// hidden primary key cannot be placed in the last column, otherwise it will cause the columns sent to
			// tae will not match the definition of schema, resulting in panic.
			if createTable.TableDef.ClusterBy != nil &&
				len(stmt.ClusterByOption.ColumnList) > 1 {
				// we must swap hide pk and cluster_by
				createTable.TableDef.Cols[idx-1], createTable.TableDef.Cols[idx] = createTable.TableDef.Cols[idx], createTable.TableDef.Cols[idx-1]
			}
		}
	}

	// handle cluster by keys
	if stmt.ClusterByOption != nil {
		if stmt.Temporary {
			return moerr.NewNotSupported(ctx.GetContext(), "cluster by with temporary table is not support")
		}
		if len(primaryKeys) > 0 {
			return moerr.NewNotSupported(ctx.GetContext(), "cluster by with primary key is not support")
		}
		lenClusterBy := len(stmt.ClusterByOption.ColumnList)
		var clusterByKeys []string
		for i := 0; i < lenClusterBy; i++ {
			colName := stmt.ClusterByOption.ColumnList[i].ColName()
			if _, ok := colMap[colName]; !ok {
				return moerr.NewInvalidInputf(ctx.GetContext(), "column '%s' doesn't exist in table", stmt.ClusterByOption.ColumnList[i].ColNameOrigin())
			}
			clusterByKeys = append(clusterByKeys, colName)
		}

		if lenClusterBy == 1 {
			clusterByColName := clusterByKeys[0]
			for _, col := range createTable.TableDef.Cols {
				if col.Name == clusterByColName {
					col.ClusterBy = true
				}
			}

			createTable.TableDef.ClusterBy = &plan.ClusterByDef{
				Name: clusterByColName,
			}
		} else {
			clusterByColName := util.BuildCompositeClusterByColumnName(clusterByKeys)
			colDef := MakeHiddenColDefByName(clusterByColName)
			colDef.Default.NullAbility = true
			createTable.TableDef.Cols = append(createTable.TableDef.Cols, colDef)
			colMap[clusterByColName] = colDef

			createTable.TableDef.ClusterBy = &plan.ClusterByDef{
				Name:         clusterByColName,
				CompCbkeyCol: colDef,
			}
		}
	}

	// check Constraint Name (include index/ unique)
	err := checkConstraintNames(uniqueIndexInfos, secondaryIndexInfos, ctx.GetContext())
	if err != nil {
		return err
	}

	// build index table
	if len(uniqueIndexInfos) != 0 {
		collations, _ := createColumnCollations(stmt)
		encoding := uniqueIndexEncoding{
			columnCollations:   collations,
			legacyBinaryPrefix: stmt.InheritedLegacyBinaryPrefixIndexes,
			rawUnique:          stmt.InheritedRawUniqueIndexes,
		}
		if err = buildUniqueIndexTable(createTable, uniqueIndexInfos, colMap, pkeyName, encoding, ctx); err != nil {
			return err
		}
	}
	if len(fullTextIndexInfos) != 0 {
		err = buildFullTextIndexTable(createTable, fullTextIndexInfos, colMap, nil, pkeyName, ctx)
		if err != nil {
			return err
		}
	}
	if len(secondaryIndexInfos) != 0 {
		err = buildSecondaryIndexDef(createTable, secondaryIndexInfos, colMap, nil, pkeyName, stmt.InheritedLegacyBinaryPrefixIndexes, ctx)
		if err != nil {
			return err
		}
	}

	// process self reference foreign keys after colDefs and indexes are processed.
	if len(fkDatasOfFKSelfRefer) > 0 {
		// for fk self refer. the column id of the tableDef is not ready.
		// setup fake column id to distinguish the columns
		for i, def := range createTable.TableDef.Cols {
			def.ColId = uint64(i)
		}
		for _, selfRefer := range fkDatasOfFKSelfRefer {
			if err := checkFkColsAreValid(ctx, selfRefer, createTable.TableDef); err != nil {
				return err
			}
		}
	}

	skip := IsFkBannedDatabase(createTable.Database)
	if !skip {
		fks, err := GetFkReferredTo(ctx, createTable.Database, createTable.TableDef.Name)
		if err != nil {
			return err
		}
		// for fk forward reference. the column id of the tableDef is not ready.
		// setup fake column id to distinguish the columns
		for i, def := range createTable.TableDef.Cols {
			def.ColId = uint64(i)
		}
		for rkey, fkDefs := range fks {
			for constraintName, defs := range fkDefs {
				data, err := buildFkDataOfForwardRefer(ctx, constraintName, defs, createTable)
				if err != nil {
					return err
				}
				info := &plan.ForeignKeyInfo{
					Db:           rkey.Db,
					Table:        rkey.Tbl,
					ColsReferred: data.ColsReferred,
					Def:          data.Def,
				}
				createTable.FksReferToMe = append(createTable.FksReferToMe, info)
			}
		}
	}

	return nil
}

// inheritPartitionUniqueEncoding applies only to a newly planned CREATE.
// A replayed COLLATE clause can select weights even though a surviving
// UNIQUE stores raw VARCHAR. Choose the marker and hidden column together,
// before allocating any table. Never reinterpret an existing backing table.
func inheritPartitionUniqueEncoding(ctx context.Context, source, fresh *plan.IndexDef, table, hidden *TableDef) error {
	if !source.Unique || source.IndexTableName == "" || len(source.Parts) != 1 ||
		!slices.Equal(source.Parts, fresh.Parts) || source.IndexAlgoParams == fresh.IndexAlgoParams {
		return nil
	}
	// Only the unadorned single-column form can acquire the Unicode
	// marker. Prefix lengths, sort order and other options have their own
	// replay rules and must pass the ordinary compatibility check.
	marker := fresh.IndexAlgoParams
	if source.IndexAlgoParams != "" {
		if fresh.IndexAlgoParams != "" {
			return nil
		}
		marker = source.IndexAlgoParams
	}
	params, err := catalog.IndexParamsStringToMap(marker)
	if err != nil {
		return err
	}
	if len(params) != 1 || params[catalog.IndexAlgoParamKeyEncoding] != unicodeCIIndexVersion {
		return nil
	}
	col := FindColumn(table.Cols, source.Parts[0])
	key := FindColumn(hidden.Cols, catalog.IndexTableIndexColName)
	if col == nil || types.T(col.Typ.Id) != types.T_varchar || key == nil ||
		(fresh.IndexAlgoParams == "" && types.T(key.Typ.Id) != types.T_varchar) ||
		(fresh.IndexAlgoParams != "" && types.T(key.Typ.Id) != types.T_varbinary) {
		return moerr.NewInternalErrorf(ctx, "invalid Unicode key for partition index %q on %q", source.IndexName, table.Name)
	}
	if source.IndexAlgoParams == "" {
		key.Typ = indexTableKeyTypeForSinglePart(col, nil)
	} else {
		key.Typ = Type{Id: int32(types.T_varbinary), Width: types.MaxVarcharLen}
	}
	fresh.IndexAlgoParams = source.IndexAlgoParams
	return nil
}

// orderPartitionCreateIndexes reorders the freshly built definitions and their
// backing tables together. Index names survive physical recreation, whereas
// randomly generated backing table names only identify members of this CREATE.
func orderPartitionCreateIndexes(ctx context.Context, stmt *tree.CreateTable, create *plan.CreateTable, source []*plan.IndexDef, physical bool) error {
	indexes := create.TableDef.Indexes
	if len(indexes) != len(source) || len(indexes) != len(create.IndexTables) {
		return moerr.NewInternalErrorf(ctx, "partition index count mismatch on %q", create.TableDef.Name)
	}
	backing := make(map[string]*plan.TableDef, len(create.IndexTables))
	for _, table := range create.IndexTables {
		if table == nil || table.Name == "" || backing[table.Name] != nil {
			return moerr.NewInternalErrorf(ctx, "invalid partition backing index table on %q", create.TableDef.Name)
		}
		backing[table.Name] = table
	}
	ordered := make([]*plan.IndexDef, 0, len(indexes))
	tables := make([]*plan.TableDef, 0, len(indexes))
	parent := &plan.TableDef{Indexes: source}
	collations, _ := createColumnCollations(stmt)
	for _, logical := range source {
		if logical == nil {
			return moerr.NewInternalErrorf(ctx, "invalid logical partition index on %q", create.TableDef.Name)
		}
		match, err := catalog.MatchPartitionIndex(logical, create.TableDef)
		if err != nil {
			return err
		}
		if match == nil || match.Unique != logical.Unique || catalog.ToLower(match.IndexAlgo) != catalog.ToLower(logical.IndexAlgo) ||
			!match.TableExist || backing[match.IndexTableName] == nil {
			return moerr.NewInternalErrorf(ctx, "missing or incompatible partition index %q (role %q) on %q", logical.IndexName, logical.IndexAlgoTableType, create.TableDef.Name)
		}
		// Only an explicit Unicode CI declaration can have both a legacy
		// raw key and a weighted key. Other declarations keep the fresh
		// encoding and must still pass the physical compatibility check.
		if len(match.Parts) == 1 && collations[match.Parts[0]] == "utf8mb4_unicode_ci" {
			if err := inheritPartitionUniqueEncoding(ctx, logical, match, create.TableDef, backing[match.IndexTableName]); err != nil {
				return err
			}
		}
		match.IndexName = logical.IndexName
		if physical {
			// Check the completed proposal against the same contract used
			// by readers and writers of already materialized partitions.
			verified, err := catalog.FindPartitionIndex(parent, create.TableDef, logical.IndexTableName)
			if err != nil {
				return err
			}
			if verified != match {
				return moerr.NewInternalErrorf(ctx, "missing partition index %q on %q", logical.IndexName, create.TableDef.Name)
			}
			// Preserve catalog metadata which cannot be expressed in the replay
			// SQL (e.g. a plugin's captured session variables). Visibility is
			// already rendered from the authoritative mo_indexes catalog.
			match.Comment = logical.Comment
			match.IndexAlgoParams = logical.IndexAlgoParams
			match.IndexAlgo = logical.IndexAlgo
			match.IndexAlgoTableType = logical.IndexAlgoTableType
			if logical.Option != nil {
				match.Option = proto.Clone(logical.Option).(*plan.IndexOption)
			} else {
				match.Option = nil
			}
		}
		ordered = append(ordered, match)
		tables = append(tables, backing[match.IndexTableName])
		delete(backing, match.IndexTableName)
	}
	create.TableDef.Indexes = ordered
	create.IndexTables = tables
	return nil
}

func appendCheckDef(
	ctx CompilerContext,
	tableDef *TableDef,
	name string,
	astExpr tree.Expr,
	columnPos int,
	inherited map[string]tree.InheritedSchemaExpr,
	enforced bool,
) error {
	return appendCheckDefWithContext(ctx, ctx.GetContext(), tableDef, name, astExpr, columnPos, inherited, enforced)
}

func appendCheckDefWithContext(
	ctx CompilerContext,
	bindCtx context.Context,
	tableDef *TableDef,
	name string,
	astExpr tree.Expr,
	columnPos int,
	inherited map[string]tree.InheritedSchemaExpr,
	enforced bool,
) error {
	if err := requireCheckConstraintProtocol(ctx.GetContext(), ctx.GetProcess()); err != nil {
		return err
	}
	if name == "" {
		name = fmt.Sprintf("__mo_chk_%d", len(tableDef.Checks)+1)
	}

	originSQL := formatCheckConstraintExpr(astExpr)
	checkExpr, changed, err := inheritBoundSchemaExpr(bindCtx, inherited[sqlcompat.ToLower(name)], astExpr, originSQL, tableDef.Cols, true)
	if err != nil {
		return err
	}
	if checkExpr == nil || changed != nil {
		rebound, err := bindCheckExpr(schemaExprRebindContext(bindCtx, checkExpr), tableDef, originSQL, columnPos)
		if err != nil {
			return err
		}
		if checkExpr != nil {
			rebound, err = preserveRetypedCheck(bindCtx, checkExpr, rebound, changed, name)
			if err != nil {
				return err
			}
		}
		checkExpr = rebound
	} else if err := validateCheckExpr(bindCtx, tableDef, checkExpr, columnPos); err != nil {
		return err
	}

	for _, check := range tableDef.Checks {
		if sqlcompat.EqualFold(check.Name, name) {
			return moerr.NewInvalidInputf(ctx.GetContext(), "duplicate check constraint name '%s'", name)
		}
	}
	tableDef.Checks = append(tableDef.Checks, &plan.CheckDef{
		Name:      name,
		Check:     checkExpr,
		OriginSql: originSQL,
	})
	if !enforced {
		tableDef.SetCheckEnforced(name, false)
	}
	return nil
}

func bindCheckExpr(ctx context.Context, tableDef *TableDef, originSQL string, columnPos int) (*plan.Expr, error) {
	colNames := make([]string, len(tableDef.Cols))
	colTypes := make([]plan.Type, len(tableDef.Cols))
	for i, col := range tableDef.Cols {
		// Keep the schema ordinal when COPY adds a column after the row ID.
		if col.Name != catalog.Row_ID {
			colNames[i] = col.Name
			colTypes[i] = col.Typ
		}
	}

	canonicalStmt, err := parsers.ParseOne(ctx, dialect.MYSQL, "select "+originSQL, 1)
	if err != nil {
		return nil, err
	}
	defer canonicalStmt.Free()
	canonicalExpr := schemaSelectExpr(canonicalStmt)
	if canonicalExpr == nil {
		return nil, moerr.NewInternalError(ctx, "invalid canonical check constraint expression")
	}

	binder := NewGeneratedColBinder(ctx, colNames, colTypes)
	binder.enableCanonicalNameConstValueCast()
	checkExpr, err := binder.BindExpr(canonicalExpr, 0, true)
	if err != nil {
		return nil, err
	}
	if err = validateCheckExpr(ctx, tableDef, checkExpr, columnPos); err != nil {
		return nil, err
	}
	checkExpr, err = bindMySQLSpecialTruthOperand(ctx, nil, nil, canonicalExpr, checkExpr)
	if err != nil {
		return nil, err
	}
	if checkExpr.Typ.Id != int32(types.T_bool) {
		return makePlan2CastExpr(ctx, checkExpr, plan.Type{Id: int32(types.T_bool)})
	}
	return checkExpr, nil
}

func schemaSelectExpr(stmt tree.Statement) tree.Expr {
	if sel, ok := stmt.(*tree.Select); ok {
		if clause, ok := sel.Select.(*tree.SelectClause); ok && len(clause.Exprs) == 1 {
			return clause.Exprs[0].Expr
		}
	}
	return nil
}

type schemaColumnOccurrence struct {
	relation int32
	position int32
}

// Use the final positions, which remap proved correspond to source ColIds.
// Casts do not add column occurrences. Keep duplicates and their order.
func schemaExprColumnOccurrences(expr *Expr) []schemaColumnOccurrence {
	var refs []schemaColumnOccurrence
	_ = visitPlanExprTree(expr, func(node *Expr) error {
		if ref := node.GetCol(); ref != nil {
			refs = append(refs, schemaColumnOccurrence{ref.RelPos, ref.ColPos})
		}
		return nil
	})
	return refs
}

func preserveRetypedCheck(ctx context.Context, old, rebound *Expr, changed []bool, name string) (*Expr, error) {
	// A stale catalog origin can resolve to a permutation of the same IDs, or
	// turn a quoted identifier into a literal. Reject both before reusing it.
	if !slices.Equal(schemaExprColumnOccurrences(old), schemaExprColumnOccurrences(rebound)) {
		return nil, moerr.NewInvalidInputf(ctx, "CHECK constraint '%s' changed column dependencies", name)
	}
	if expr, ok := preserveRetypedSchemaSubtree(old, rebound, changed); ok {
		return expr, nil
	}
	return nil, moerr.NewInvalidInputf(ctx, "cannot preserve binding of CHECK constraint '%s' after changing a column type", name)
}

func preserveRetypedSchemaSubtree(old, rebound *Expr, changed []bool) (*Expr, bool) {
	if old == nil || rebound == nil {
		return nil, false
	}
	oldRefs := schemaExprColumnOccurrences(old)
	if !slices.Equal(oldRefs, schemaExprColumnOccurrences(rebound)) {
		return nil, false
	}
	unchanged := true
	for _, ref := range oldRefs {
		unchanged = unchanged && !changed[ref.position]
	}
	if unchanged && isSameColumnType(old.Typ, rebound.Typ) {
		// Preserve the complete original expression, including implicit casts
		// and overload semantics that its displayed SQL cannot reconstruct.
		return old, true
	}
	// Retyping can insert or remove coercions. Compare the underlying nodes,
	// then keep the casts from the rebind on this changed path.
	oldCore := *schemaExprAfterImplicitCasts(&old)
	newCore := schemaExprAfterImplicitCasts(&rebound)
	if unchanged && isSameColumnType(oldCore.Typ, (*newCore).Typ) {
		*newCore = oldCore
		return rebound, true
	}
	oldFn, newFn := oldCore.GetF(), (*newCore).GetF()
	switch {
	case oldFn != nil && newFn != nil:
		id := oldFn.GetFunc().GetObj()
		newID := newFn.GetFunc().GetObj()
		fid, _ := function.DecodeOverloadID(id)
		newFID, _ := function.DecodeOverloadID(newID)
		if unchanged || fid != newFID || len(oldFn.Args) != len(newFn.Args) ||
			(fid == function.CONVERT_TZ || fid == function.CAST) && oldCore.Typ.Id != (*newCore).Typ.Id {
			return nil, false
		}
		if id != newID {
			if fid == function.CONVERT_TZ || fid == function.CAST || fid == function.STR_TO_DATE ||
				function.IsLegacyPeriodOverload(id) != function.IsLegacyPeriodOverload(newID) ||
				function.IsFullPrecisionTemporalComparison(id) || function.IsFullPrecisionTemporalComparison(newID) ||
				!schemaExprColumnTypeIDChanged(oldCore, *newCore) {
				return nil, false
			}
		}
		if !preserveRetypedSchemaArgs(oldFn.Args, newFn.Args, changed) {
			return nil, false
		}
	case oldCore.GetList() != nil && (*newCore).GetList() != nil:
		if !preserveRetypedSchemaArgs(oldCore.GetList().List, (*newCore).GetList().List, changed) {
			return nil, false
		}
	case oldCore.GetCol() != nil && (*newCore).GetCol() != nil:
		// The ordered correspondence check has verified this reference.
	default:
		// Literal operands can acquire a new coercion, but the value under
		// those casts must still be the value from the stored expression.
		oldLit, newLit := oldCore.GetLit(), (*newCore).GetLit()
		if oldLit == nil || newLit == nil || !proto.Equal(oldLit, newLit) {
			return nil, false
		}
	}
	return rebound, true
}

func schemaExprColumnTypeIDChanged(old, rebound *Expr) bool {
	var oldIDs, newIDs []int32
	_ = visitPlanExprTree(old, func(node *Expr) error {
		if node.GetCol() != nil {
			oldIDs = append(oldIDs, node.Typ.Id)
		}
		return nil
	})
	_ = visitPlanExprTree(rebound, func(node *Expr) error {
		if node.GetCol() != nil {
			newIDs = append(newIDs, node.Typ.Id)
		}
		return nil
	})
	return !slices.Equal(oldIDs, newIDs)
}

func preserveRetypedSchemaArgs(old, rebound []*Expr, changed []bool) bool {
	if len(old) != len(rebound) {
		return false
	}
	for i, arg := range old {
		preserved, ok := preserveRetypedSchemaSubtree(arg, rebound[i], changed)
		if !ok {
			return false
		}
		rebound[i] = preserved
	}
	return true
}

func schemaExprAfterImplicitCasts(expr **Expr) **Expr {
	for {
		fn := (*expr).GetF()
		if fn == nil || len(fn.Args) != 2 || fn.Args[1].GetT() == nil {
			return expr
		}
		obj := fn.GetFunc().GetObj()
		if obj != function.EncodeOverloadID(function.CAST, 0) &&
			obj != function.EncodeOverloadID(function.CAST_STRICT, 0) {
			return expr
		}
		expr = &fn.Args[0]
	}
}

func inheritBoundSchemaExpr(
	ctx context.Context,
	source tree.InheritedSchemaExpr,
	targetAST tree.Expr,
	targetSQL string,
	target []*ColDef,
	sameResultType bool,
) (*plan.Expr, []bool, error) {
	if source.Expr == nil || source.SQL == "" ||
		(source.SQL != targetSQL && !schemaExprMatchesSQL(ctx, targetAST, source.SQL)) {
		if source.RequireSameBinding {
			return nil, nil, moerr.NewInvalidInputf(ctx, "cannot reuse the binding for schema expression %q", targetSQL)
		}
		return nil, nil, nil
	}

	// ALTER can change ordinals while keeping the original SQL. Remap the
	// saved references first so partial reconstruction can keep unchanged
	// paths and verify that the rebound expression uses the same columns.
	expr := DeepCopyExpr(source.Expr)
	var changed []bool
	if !sameResultType {
		changed = make([]bool, len(target))
	}
	if err := visitPlanExprTree(expr, func(node *plan.Expr) error {
		ref := node.GetCol()
		if ref == nil {
			return nil
		}
		if ref.RelPos != 0 || ref.ColPos < 0 || int(ref.ColPos) >= len(source.Columns) {
			return moerr.NewInvalidInputf(ctx, "invalid inherited column reference in schema expression %q", targetSQL)
		}
		old := source.Columns[ref.ColPos]
		pos := slices.IndexFunc(target, func(col *ColDef) bool { return col.Name == old.Name })
		if pos < 0 {
			return moerr.NewInvalidInputf(ctx, "cannot reuse the binding for schema expression %q without column %q", targetSQL, old.Name)
		}
		ref.ColPos = int32(pos)
		if !sameReplayColumnType(old.Typ, target[pos].Typ) {
			if changed == nil {
				changed = make([]bool, len(target))
			}
			changed[pos] = true
		}
		return nil
	}); err != nil {
		return nil, nil, err
	}
	if changed != nil && source.RequireSameBinding {
		return nil, nil, moerr.NewInvalidInputf(ctx, "cannot reuse the binding for schema expression %q after changing its types", targetSQL)
	}
	return expr, changed, nil
}

// Compare parsed expressions with quoted identifiers so an identifier such as
// `1` remains distinct from the numeric literal 1.
func schemaExprMatchesSQL(ctx context.Context, target tree.Expr, sql string) bool {
	stmt, err := parsers.ParseOne(ctx, dialect.MYSQL, "select "+sql, 1)
	if err != nil {
		return false
	}
	defer stmt.Free()
	expr := unwrapParenExpr(schemaSelectExpr(stmt))
	return expr != nil && formatCheckConstraintExpr(expr, tree.WithNormalizedExprNames()) ==
		formatCheckConstraintExpr(unwrapParenExpr(target), tree.WithNormalizedExprNames())
}

// Reconstructed CREATE statements emit visible columns in catalog order. The
// slot in that stream identifies the source column even though the destination
// has no catalog IDs yet. Verify the layout before translating any references.
func replayBoundSchemaExpr(ctx context.Context, bound *plan.Expr, source, target []*ColDef) (*plan.Expr, error) {
	positions := make([]int32, len(source))
	dest := 0
	for i, col := range source {
		positions[i] = -1
		if col.Hidden || col.Name == catalog.Row_ID {
			continue
		}
		if dest == len(target) || !SameColumnName(col.Name, target[dest].Name) {
			return nil, moerr.NewInternalError(ctx, "schema reconstruction changed the column order")
		}
		positions[i] = int32(dest)
		dest++
	}
	expr := DeepCopyExpr(bound)
	err := visitPlanExprTree(expr, func(node *plan.Expr) error {
		ref := node.GetCol()
		if ref == nil {
			return nil
		}
		if ref.RelPos != 0 || ref.ColPos < 0 || int(ref.ColPos) >= len(positions) || positions[ref.ColPos] < 0 {
			return moerr.NewInternalError(ctx, "invalid bound column reference in schema reconstruction")
		}
		ref.ColPos = positions[ref.ColPos]
		return nil
	})
	return expr, err
}

func formatCheckConstraintExpr(expr tree.Expr, extra ...tree.FmtCtxOption) string {
	opts := []tree.FmtCtxOption{
		tree.WithSingleQuoteString(),
		tree.WithQuoteIdentifier(),
		tree.WithModeIndependentStringLiterals(),
	}
	fmtCtx := tree.NewFmtCtx(dialect.MYSQL, append(opts, extra...)...)
	expr.Format(fmtCtx)
	return fmtCtx.String()
}

func validateCheckExpr(ctx context.Context, tableDef *TableDef, expr *plan.Expr, columnPos int) error {
	if expr == nil {
		return moerr.NewInvalidInput(ctx, "check constraint expression cannot be empty")
	}
	switch e := expr.Expr.(type) {
	case *plan.Expr_Col:
		pos := int(e.Col.ColPos)
		if pos < 0 || pos >= len(tableDef.Cols) {
			return moerr.NewInvalidInput(ctx, "check constraint references an invalid column")
		}
		if columnPos >= 0 && pos != columnPos {
			return moerr.NewInvalidInputf(
				ctx,
				"column check constraint cannot refer to column '%s'",
				tableDef.Cols[pos].OriginName,
			)
		}
		if tableDef.Cols[pos].Typ.AutoIncr {
			return moerr.NewInvalidInputf(
				ctx,
				"check constraint cannot refer to auto-increment column '%s'",
				tableDef.Cols[pos].OriginName,
			)
		}
	case *plan.Expr_V:
		return moerr.NewInvalidInput(ctx, "check constraint cannot refer to a variable")
	case *plan.Expr_P:
		return moerr.NewInvalidInput(ctx, "check constraint cannot contain a parameter marker")
	case *plan.Expr_F:
		switch strings.ToLower(e.F.Func.ObjName) {
		case "connection_id",
			"current_account_id",
			"current_account_name",
			"current_role",
			"current_role_id",
			"current_role_name",
			"current_user",
			"current_user_id",
			"current_user_name",
			"database",
			"found_rows",
			"last_insert_id",
			"row_count",
			"session_user",
			"system_user",
			"user":
			return moerr.NewInvalidInputf(
				ctx,
				"check constraint cannot contain session-dependent function '%s'",
				e.F.Func.ObjName,
			)
		}
		if err := checkSchemaExprFunctions(ctx, expr); err != nil {
			return moerr.NewInvalidInputf(
				ctx,
				"check constraint cannot contain a non-deterministic function",
			)
		}
		for _, arg := range e.F.Args {
			if err := validateCheckExpr(ctx, tableDef, arg, columnPos); err != nil {
				return err
			}
		}
	case *plan.Expr_List:
		for _, item := range e.List.List {
			if err := validateCheckExpr(ctx, tableDef, item, columnPos); err != nil {
				return err
			}
		}
	}
	return nil
}

func restoreIntervalSyntaxForCTAS(sql string) string {
	var out strings.Builder
	for i := 0; i < len(sql); {
		if sql[i] == '\'' || sql[i] == '"' {
			next := skipQuotedStringForCTAS(sql, i, sql[i])
			out.WriteString(sql[i:next])
			i = next
			continue
		}
		if sql[i] == '`' {
			next := skipBacktickIdentifierForCTAS(sql, i)
			out.WriteString(sql[i:next])
			i = next
			continue
		}
		if !hasIntervalKeywordAt(sql, i) {
			out.WriteByte(sql[i])
			i++
			continue
		}

		expr, unit, next, ok := parseIntervalCall(sql, i)
		if !ok || !isIntervalUnitToken(unit) {
			out.WriteByte(sql[i])
			i++
			continue
		}

		out.WriteString("interval ")
		out.WriteString(strings.TrimSpace(expr))
		out.WriteByte(' ')
		out.WriteString(strings.TrimSpace(unit))
		i = next
	}
	return out.String()
}

func parseIntervalCall(sql string, start int) (expr string, unit string, next int, ok bool) {
	const prefix = "interval("
	pos := start + len(prefix)
	depth := 1
	comma := -1

	for pos < len(sql) {
		ch := sql[pos]
		if ch == '\'' || ch == '"' {
			pos = skipQuotedStringForCTAS(sql, pos, ch)
			continue
		}
		if ch == '`' {
			pos = skipBacktickIdentifierForCTAS(sql, pos)
			continue
		}
		switch ch {
		case '(':
			depth++
		case ')':
			depth--
			if depth == 0 {
				if comma == -1 {
					return "", "", 0, false
				}
				return sql[start+len(prefix) : comma], sql[comma+1 : pos], pos + 1, true
			}
		case ',':
			if depth == 1 && comma == -1 {
				comma = pos
			}
		}
		pos++
	}
	return "", "", 0, false
}

func hasIntervalKeywordAt(sql string, start int) bool {
	const keyword = "interval"
	end := start + len(keyword)
	if end >= len(sql) || sql[end] != '(' || !strings.EqualFold(sql[start:end], keyword) {
		return false
	}
	return start == 0 || !isSQLIdentifierByte(sql[start-1])
}

func isSQLIdentifierByte(ch byte) bool {
	return ch >= 0x80 || ch >= 'a' && ch <= 'z' || ch >= 'A' && ch <= 'Z' ||
		ch >= '0' && ch <= '9' || ch == '_' || ch == '$'
}

func skipQuotedStringForCTAS(sql string, start int, quote byte) int {
	for pos := start + 1; pos < len(sql); pos++ {
		if sql[pos] == '\\' {
			if pos+1 < len(sql) {
				pos++
			}
			continue
		}
		if sql[pos] != quote {
			continue
		}
		if pos+1 < len(sql) && sql[pos+1] == quote {
			pos++
			continue
		}
		return pos + 1
	}
	return len(sql)
}

func skipBacktickIdentifierForCTAS(sql string, start int) int {
	for pos := start + 1; pos < len(sql); pos++ {
		if sql[pos] != '`' {
			continue
		}
		if pos+1 < len(sql) && sql[pos+1] == '`' {
			pos++
			continue
		}
		return pos + 1
	}
	return len(sql)
}

func isIntervalUnitToken(unit string) bool {
	switch strings.ToLower(strings.Trim(strings.TrimSpace(unit), "`'\"")) {
	case "microsecond", "second", "minute", "hour", "day", "week", "month", "quarter", "year",
		"second_microsecond", "minute_microsecond", "minute_second", "hour_microsecond",
		"hour_second", "hour_minute", "day_microsecond", "day_second", "day_minute",
		"day_hour", "year_month":
		return true
	default:
		return false
	}
}

func getRefAction(typ tree.ReferenceOptionType) plan.ForeignKeyDef_RefAction {
	switch typ {
	case tree.REFERENCE_OPTION_CASCADE:
		return plan.ForeignKeyDef_CASCADE
	case tree.REFERENCE_OPTION_NO_ACTION:
		return plan.ForeignKeyDef_NO_ACTION
	case tree.REFERENCE_OPTION_RESTRICT:
		return plan.ForeignKeyDef_RESTRICT
	case tree.REFERENCE_OPTION_SET_NULL:
		return plan.ForeignKeyDef_SET_NULL
	case tree.REFERENCE_OPTION_SET_DEFAULT:
		return plan.ForeignKeyDef_SET_DEFAULT
	default:
		return plan.ForeignKeyDef_RESTRICT
	}
}

// buildFullTextIndexTable routes each fulltext index through the
// fulltext plugin's plan.BuildFullTextIndexDefs hook (lifted body
// lives at pkg/fulltext/plugin/plan/schema.go). It keeps the
// batched, in-place-append signature the legacy callers used.
func buildFullTextIndexTable(createTable *plan.CreateTable, indexInfos []*tree.FullTextIndex, colMap map[string]*ColDef, existedIndexes []*plan.IndexDef, pkeyName string, ctx CompilerContext) error {
	if err := checkFulltextEngineConflict(indexInfos, existedIndexes, ctx); err != nil {
		return err
	}
	for _, indexInfo := range indexInfos {
		algo := catalog.MOIndexFullTextAlgo.ToString()
		if indexInfo.IsV2 {
			algo = catalog.MoIndexFullText2Algo.ToString()
		}
		p, ok := indexplugin.Get(algo)
		if !ok {
			return moerr.NewInternalErrorNoCtx(algo + " plugin not registered")
		}
		idxDefs, tblDefs, err := p.Plan().BuildFullTextIndexDefs(
			ctx, indexInfo, colMap, existedIndexes, pkeyName,
		)
		if err != nil {
			return err
		}
		// Capture the plugin's build-time session vars (BuildSessionVars) into each
		// index def's algo_params.session_vars so background builds (idxcron reindex,
		// ISCP async, clone, and restore) reproduce the create-time configuration.
		if ctx != nil {
			if names := p.Catalog().BuildSessionVars(); len(names) > 0 {
				sv, cerr := compileplugin.CaptureVars(ctx.ResolveVariable, names)
				if cerr != nil {
					return cerr
				}
				if len(sv) > 0 {
					for _, idxDef := range idxDefs {
						flat := map[string]string{}
						if idxDef.IndexAlgoParams != "" {
							if flat, err = catalog.IndexParamsStringToMap(idxDef.IndexAlgoParams); err != nil {
								return err
							}
						}
						if idxDef.IndexAlgoParams, err = catalog.IndexParamsMapToJsonStringWithSessionVars(flat, sv); err != nil {
							return err
						}
					}
				}
			}
		}
		for _, def := range idxDefs {
			def.Visible = indexInfo.IndexOption == nil || indexInfo.IndexOption.Visible != tree.VISIBLE_TYPE_INVISIBLE
		}
		createTable.IndexTables = append(createTable.IndexTables, tblDefs...)
		createTable.TableDef.Indexes = append(createTable.TableDef.Indexes, idxDefs...)
	}
	return nil
}

// ftColSetKey makes the fulltext column set order-independent. A classic and a
// FULLTEXT2 index over the same columns would make MATCH routing depend on
// catalog enumeration order, so reject that ambiguous state at DDL time.
func ftColSetKey(cols []string) string {
	c := append([]string(nil), cols...)
	slices.Sort(c)
	return strings.Join(c, "\x00")
}

func checkFulltextEngineConflict(indexInfos []*tree.FullTextIndex, existedIndexes []*plan.IndexDef, ctx CompilerContext) error {
	engine := make(map[string]bool)
	for _, idx := range existedIndexes {
		v2 := catalog.IsFullText2IndexAlgo(idx.IndexAlgo)
		if !v2 && !catalog.IsFullTextIndexAlgo(idx.IndexAlgo) {
			continue
		}
		engine[ftColSetKey(idx.Parts)] = v2
	}
	for _, info := range indexInfos {
		cols := make([]string, 0, len(info.KeyParts))
		for _, kp := range info.KeyParts {
			cols = append(cols, kp.ColName.ColName())
		}
		key := ftColSetKey(cols)
		if prev, ok := engine[key]; ok && prev != info.IsV2 {
			return moerr.NewInvalidInput(ctx.GetContext(),
				"cannot create both a FULLTEXT and a FULLTEXT2 index on the same column(s); drop the existing one first")
		}
		engine[key] = info.IsV2
	}
	return nil
}

func (enc uniqueIndexEncoding) setKeyParams(idx *IndexDef, key *ColDef, parts []*tree.KeyPart, binaryPrefix bool) error {
	var err error
	idx.IndexAlgoParams, err = catalog.AddIndexPrefixLengthsToParams(idx.IndexAlgoParams, parts)
	if err != nil {
		return err
	}
	idx.IndexAlgoParams, err = catalog.AddIndexKeyPartOrderToParams(idx.IndexAlgoParams, parts)
	if err != nil {
		return err
	}
	if binaryPrefix {
		idx.IndexAlgoParams, err = catalog.AddBinaryPrefixBytesV1EncodingToParams(idx.IndexAlgoParams)
		if err != nil {
			return err
		}
	}
	return enc.markUnicodeCIIndex(idx, key)
}

func buildUniqueIndexTable(createTable *plan.CreateTable, indexInfos []*tree.UniqueIndex, colMap map[string]*ColDef, pkeyName string, encoding uniqueIndexEncoding, ctx CompilerContext) error {
	for _, indexInfo := range indexInfos {
		// Standalone CREATE UNIQUE INDEX can supply expressions without a column name.
		for _, part := range indexInfo.KeyParts {
			if part == nil || part.Expr != nil || part.ColName == nil {
				return moerr.NewNotSupported(ctx.GetContext(), "unique expression indexes")
			}
		}
		indexName := indexInfo.GetIndexName()
		binaryPrefixBytesV1 := !encoding.legacyBinaryPrefix[sqlcompat.ToLower(indexName)]
		indexDef := &plan.IndexDef{}
		indexDef.Unique = true
		indexDef.Visible = indexInfo.IndexOption == nil || indexInfo.IndexOption.Visible != tree.VISIBLE_TYPE_INVISIBLE

		indexTableName, err := util.BuildIndexTableName(ctx.GetContext(), true)

		if err != nil {
			return err
		}
		tableDef := &TableDef{
			Name: indexTableName,
		}
		indexParts := make([]string, 0)

		for _, keyPart := range indexInfo.KeyParts {
			nameOrigin := keyPart.ColName.ColNameOrigin()
			name := keyPart.ColName.ColName()
			if _, ok := colMap[name]; !ok {
				return moerr.NewInvalidInputf(ctx.GetContext(), "column '%s' is not exist", nameOrigin)
			}
			if err := checkIndexColumnSupportability(ctx.GetContext(), colMap[name], keyPart, "unique"); err != nil {
				return err
			}

			indexParts = append(indexParts, name)
		}

		var keyName string
		if len(indexInfo.KeyParts) == 1 {
			keyName = catalog.IndexTableIndexColName
			keyPart := indexInfo.KeyParts[0]
			colName := keyPart.ColName.ColName()
			colDef := &ColDef{
				Name: keyName,
				Alg:  plan.CompressType_Lz4,
				Typ:  indexTableKeyTypeForSinglePartWithEncoding(colMap[colName], keyPart, binaryPrefixBytesV1),
				Default: &plan.Default{
					NullAbility:  false,
					Expr:         nil,
					OriginString: "",
				},
			}
			tableDef.Cols = append(tableDef.Cols, colDef)
			tableDef.Pkey = &PrimaryKeyDef{
				Names:       []string{keyName},
				PkeyColName: keyName,
			}
		} else {
			keyName = catalog.IndexTableIndexColName
			colDef := &ColDef{
				Name: keyName,
				Alg:  plan.CompressType_Lz4,
				Typ: Type{
					Id:    int32(types.T_varchar),
					Width: types.MaxVarcharLen,
				},
				Default: &plan.Default{
					NullAbility:  false,
					Expr:         nil,
					OriginString: "",
				},
			}
			tableDef.Cols = append(tableDef.Cols, colDef)
			tableDef.Pkey = &PrimaryKeyDef{
				Names:       []string{keyName},
				PkeyColName: keyName,
			}
		}
		if pkeyName != "" {
			colDef := &ColDef{
				Name: catalog.IndexTablePrimaryColName,
				Alg:  plan.CompressType_Lz4,
				Typ: plan.Type{
					// don't copy auto increment
					Id:    colMap[pkeyName].Typ.Id,
					Width: colMap[pkeyName].Typ.Width,
					Scale: colMap[pkeyName].Typ.Scale,
				},
				Default: &plan.Default{
					NullAbility:  false,
					Expr:         nil,
					OriginString: "",
				},
			}
			tableDef.Cols = append(tableDef.Cols, colDef)
		}

		properties := []*plan.Property{
			{
				Key:   catalog.SystemRelAttr_Kind,
				Value: catalog.SystemIndexRel,
			},
		}
		tableDef.Defs = append(tableDef.Defs, &plan.TableDef_DefType{
			Def: &plan.TableDef_DefType_Properties{
				Properties: &plan.PropertiesDef{
					Properties: properties,
				},
			}})

		// indexDef.IndexName = indexInfo.Name
		indexDef.IndexName = indexName
		indexDef.IndexTableName = indexTableName
		indexDef.Parts = indexParts
		indexDef.TableExist = true
		if indexInfo.IndexOption != nil {
			indexDef.Comment = indexInfo.IndexOption.Comment
		} else {
			indexDef.Comment = ""
		}
		binaryPrefix := binaryPrefixBytesV1 && hasBinaryPrefixKeyPart(colMap, indexInfo.KeyParts)
		if err := encoding.setKeyParams(indexDef, tableDef.Cols[0], indexInfo.KeyParts, binaryPrefix); err != nil {
			return err
		}
		createTable.IndexTables = append(createTable.IndexTables, tableDef)
		createTable.TableDef.Indexes = append(createTable.TableDef.Indexes, indexDef)
	}
	return nil
}

// buildIndexAlgoParams converts the parsed CREATE INDEX options into the
// algo_params JSON. Per-algo parameter rules live in each index plugin's
// Catalog().ParamsFromTree hook; non-plugin algorithms (btree/rtree/master)
// fall through to catalog (which produces no algo_params for them).
func buildIndexAlgoParams(indexInfo *tree.Index) (string, error) {
	if p, ok := indexplugin.Get(indexInfo.KeyType.ToString()); ok {
		res, err := p.Catalog().ParamsFromTree(indexInfo)
		if err != nil {
			return "", err
		}
		if len(res) == 0 {
			return "", nil
		}
		return catalog.IndexParamsMapToJsonString(res)
	}
	return catalog.IndexParamsToJsonString(indexInfo)
}

func buildSecondaryIndexDef(createTable *plan.CreateTable, indexInfos []*tree.Index, colMap map[string]*ColDef, existedIndexes []*plan.IndexDef, pkeyName string, legacyBinaryPrefix map[string]bool, ctx CompilerContext) (err error) {
	if len(pkeyName) == 0 {
		return moerr.NewInternalErrorNoCtx("primary key cannot be empty for secondary index")
	}

	for _, indexInfo := range indexInfos {
		err = checkIndexKeypartSupportability(ctx.GetContext(), indexInfo.KeyParts)
		if err != nil {
			return err
		}
		if err = checkSpatialIndexColumnSupport(ctx, indexInfo, colMap); err != nil {
			return err
		}

		var indexDef []*plan.IndexDef
		var tableDef []*TableDef
		switch indexInfo.KeyType {
		case tree.INDEX_TYPE_BTREE, tree.INDEX_TYPE_INVALID, tree.INDEX_TYPE_RTREE:
			indexDef, tableDef, err = buildRegularSecondaryIndexDef(ctx, indexInfo, colMap, pkeyName, legacyBinaryPrefix)
		case tree.INDEX_TYPE_MASTER:
			indexDef, tableDef, err = buildMasterSecondaryIndexDef(ctx, indexInfo, colMap, pkeyName)
		default:
			// Vector-index algorithms live in pkg/vectorindex/<algo>/plugin/plan
			// (BuildSecondaryIndexDefs). Any KeyType registered with the
			// plugin registry is supported; anything else is rejected.
			if p, ok := indexplugin.Get(indexInfo.KeyType.ToString()); ok {
				indexDef, tableDef, err = p.Plan().BuildSecondaryIndexDefs(ctx, indexInfo, colMap, existedIndexes, pkeyName)
			} else {
				return moerr.NewInvalidInputNoCtxf("unsupported index type: %s", indexInfo.KeyType.ToString())
			}
		}

		if err != nil {
			return err
		}
		for _, def := range indexDef {
			def.Visible = indexInfo.IndexOption == nil || indexInfo.IndexOption.Visible != tree.VISIBLE_TYPE_INVISIBLE
		}
		createTable.IndexTables = append(createTable.IndexTables, tableDef...)
		createTable.TableDef.Indexes = append(createTable.TableDef.Indexes, indexDef...)

	}
	return nil
}

func checkSpatialIndexColumnSupport(ctx CompilerContext, indexInfo *tree.Index, colMap map[string]*ColDef) error {
	if indexInfo.KeyType != tree.INDEX_TYPE_RTREE {
		return nil
	}
	if len(indexInfo.KeyParts) != 1 {
		return moerr.NewNotSupported(ctx.GetContext(), "SPATIAL INDEX only supports a single GEOMETRY column")
	}

	name := indexInfo.KeyParts[0].ColName.ColName()
	nameOrigin := indexInfo.KeyParts[0].ColName.ColNameOrigin()
	col, ok := colMap[name]
	if !ok {
		return moerr.NewInvalidInputf(ctx.GetContext(), "column '%s' is not exist", nameOrigin)
	}
	if !isGeometryPlanType(&col.Typ) {
		return moerr.NewNotSupported(ctx.GetContext(), fmt.Sprintf("SPATIAL INDEX can only be created on GEOMETRY column '%s'", nameOrigin))
	}
	return nil
}

// buildMasterSecondaryIndexDef will create hidden internal table with schema.
//
// create table __mo_index_secondary_xxx (
//
//	__mo_index_idx_col varchar,
//	__mo_index_pri_col src_pk_type,
//	primary key __mo_index_idx_col,
//
// )
func buildMasterSecondaryIndexDef(ctx CompilerContext, indexInfo *tree.Index, colMap map[string]*ColDef, pkeyName string) ([]*plan.IndexDef, []*TableDef, error) {
	// 1. indexDef init
	indexDef := &plan.IndexDef{}
	indexDef.Unique = false

	// 2. tableDef init
	indexTableName, err := util.BuildIndexTableName(ctx.GetContext(), false)
	if err != nil {
		return nil, nil, err
	}
	tableDef := &TableDef{
		Name: indexTableName,
	}

	nameCount := make(map[string]int)
	// Note: Index Parts will store the ColName, as Parts is used to populate mo_index_table.
	// However, when inserting Index, we convert Parts (ie ColName) to ColIdx.
	indexParts := make([]string, 0)

	for _, keyPart := range indexInfo.KeyParts {
		nameOrigin := keyPart.ColName.ColNameOrigin()
		name := keyPart.ColName.ColName()
		if _, ok := colMap[name]; !ok {
			return nil, nil, moerr.NewInvalidInputf(ctx.GetContext(), "column '%s' is not exist", nameOrigin)
		}
		if colMap[name].Typ.Id != int32(types.T_varchar) {
			return nil, nil, moerr.NewNotSupported(ctx.GetContext(), fmt.Sprintf("column '%s' is not varchar type.", nameOrigin))
		}
		indexParts = append(indexParts, name)
	}

	var keyName = catalog.MasterIndexTableIndexColName
	colDef := &ColDef{
		Name: keyName,
		Alg:  plan.CompressType_Lz4,
		Typ: Type{
			Id:    int32(types.T_varchar),
			Width: types.MaxVarcharLen,
		},
		Default: &plan.Default{
			NullAbility:  false,
			Expr:         nil,
			OriginString: "",
		},
	}
	tableDef.Cols = append(tableDef.Cols, colDef)
	tableDef.Pkey = &PrimaryKeyDef{
		Names:       []string{keyName},
		PkeyColName: keyName,
	}
	if pkeyName != "" {
		pkColDef := &ColDef{
			Name: catalog.MasterIndexTablePrimaryColName,
			Alg:  plan.CompressType_Lz4,
			Typ: plan.Type{
				// don't copy auto increment
				Id:    colMap[pkeyName].Typ.Id,
				Width: colMap[pkeyName].Typ.Width,
				Scale: colMap[pkeyName].Typ.Scale,
			},
			Default: &plan.Default{
				NullAbility:  false,
				Expr:         nil,
				OriginString: "",
			},
		}
		tableDef.Cols = append(tableDef.Cols, pkColDef)
	}

	properties := []*plan.Property{
		{
			Key:   catalog.SystemRelAttr_Kind,
			Value: catalog.SystemIndexRel,
		},
	}
	tableDef.Defs = append(tableDef.Defs, &plan.TableDef_DefType{
		Def: &plan.TableDef_DefType_Properties{
			Properties: &plan.PropertiesDef{
				Properties: properties,
			},
		}})

	if indexInfo.Name == "" {
		firstPart := indexInfo.KeyParts[0].ColName.ColName()
		nameCount[firstPart]++
		count := nameCount[firstPart]
		indexName := firstPart
		if count > 1 {
			indexName = firstPart + "_" + strconv.Itoa(count)
		}
		indexDef.IndexName = indexName
	} else {
		indexDef.IndexName = indexInfo.Name
	}

	indexDef.IndexTableName = indexTableName
	indexDef.Parts = indexParts
	indexDef.TableExist = true
	indexDef.IndexAlgo = indexInfo.KeyType.ToString()
	indexDef.IndexAlgoTableType = ""

	if indexInfo.IndexOption != nil {
		indexDef.Comment = indexInfo.IndexOption.Comment

		params, err := buildIndexAlgoParams(indexInfo)
		if err != nil {
			return nil, nil, err
		}
		indexDef.IndexAlgoParams = params
	} else {
		indexDef.Comment = ""
		indexDef.IndexAlgoParams = ""
	}
	indexDef.IndexAlgoParams, err = catalog.AddIndexPrefixLengthsToParams(indexDef.IndexAlgoParams, indexInfo.KeyParts)
	if err != nil {
		return nil, nil, err
	}
	return []*plan.IndexDef{indexDef}, []*TableDef{tableDef}, nil
}

// buildRegularSecondingIndexDef will create a hidden index table with schema
//
// when number of primary key == 1
//
// create table __mo_index_secondary_xxx (
//
//	__mo_index_idx_col src_pk_type,
//	__mo_index_pri_col src_pk_type,
//	primary key __mo_index_idx_col,
//
// )
//
// when number of primary key > 1
//
// create table __mo_index_secondary_xxx (
//
//	__mo_index_idx_col varchar,
//	__mo_index_pri_col src_pk_type,
//	primary key __mo_index_idx_col,
//
// )
func buildRegularSecondaryIndexDef(ctx CompilerContext, indexInfo *tree.Index, colMap map[string]*ColDef, pkeyName string, legacyBinaryPrefix map[string]bool) ([]*plan.IndexDef, []*TableDef, error) {

	// 1. indexDef init
	indexDef := &plan.IndexDef{}
	indexDef.Unique = false
	spatialIndex := indexInfo.KeyType == tree.INDEX_TYPE_RTREE

	// 2. tableDef init
	indexTableName, err := util.BuildIndexTableName(ctx.GetContext(), false)
	if err != nil {
		return nil, nil, err
	}
	tableDef := &TableDef{
		Name: indexTableName,
	}

	nameCount := make(map[string]int)
	indexParts := make([]string, 0)

	isPkAlreadyPresentInIndexParts := false
	for _, keyPart := range indexInfo.KeyParts {
		name := keyPart.ColName.ColName()
		if _, ok := colMap[name]; !ok {
			return nil, nil, moerr.NewInvalidInputf(ctx.GetContext(), "column '%s' is not exist", keyPart.ColName.ColNameOrigin())
		}
		indexKind := "secondary"
		if indexInfo.KeyType == tree.INDEX_TYPE_RTREE {
			indexKind = "rtree"
		}
		if err := checkIndexColumnSupportability(ctx.GetContext(), colMap[name], keyPart, indexKind); err != nil {
			return nil, nil, err
		}

		if strings.Compare(name, pkeyName) == 0 || catalog.IsAlias(name) {
			isPkAlreadyPresentInIndexParts = true
		}
		indexParts = append(indexParts, name)
	}

	if !isPkAlreadyPresentInIndexParts {
		indexParts = append(indexParts, catalog.CreateAlias(pkeyName))
	}

	indexName := indexInfo.Name
	if indexName == "" {
		firstPart := indexInfo.KeyParts[0].ColName.ColName()
		nameCount[firstPart]++
		count := nameCount[firstPart]
		indexName = firstPart
		if count > 1 {
			indexName = firstPart + "_" + strconv.Itoa(count)
		}
	}
	binaryPrefixBytesV1 := !legacyBinaryPrefix[sqlcompat.ToLower(indexName)]

	var keyName string
	if len(indexParts) == 1 {
		// This means indexParts only contains the primary key column
		keyName = catalog.IndexTableIndexColName
		var singleKeyPart *tree.KeyPart
		if len(indexInfo.KeyParts) == 1 {
			singleKeyPart = indexInfo.KeyParts[0]
		}
		colDef := &ColDef{
			Name: keyName,
			Alg:  plan.CompressType_Lz4,
			Typ:  indexTableKeyTypeForSinglePartWithEncoding(colMap[pkeyName], singleKeyPart, binaryPrefixBytesV1),
			Default: &plan.Default{
				NullAbility:  false,
				Expr:         nil,
				OriginString: "",
			},
		}
		tableDef.Cols = append(tableDef.Cols, colDef)
		tableDef.Pkey = &PrimaryKeyDef{
			Names:       []string{keyName},
			PkeyColName: keyName,
		}
	} else {
		keyName = catalog.IndexTableIndexColName
		idxColType := Type{
			Id:    int32(types.T_varchar),
			Width: types.MaxVarcharLen,
		}
		if spatialIndex {
			idxColType = colMap[indexParts[0]].Typ
		}
		colDef := &ColDef{
			Name: keyName,
			Alg:  plan.CompressType_Lz4,
			Typ:  idxColType,
			Default: &plan.Default{
				NullAbility:  false,
				Expr:         nil,
				OriginString: "",
			},
		}
		tableDef.Cols = append(tableDef.Cols, colDef)
		tableDef.Pkey = &PrimaryKeyDef{
			Names:       []string{keyName},
			PkeyColName: keyName,
		}
	}
	if pkeyName != "" {
		colDef := &ColDef{
			Name: catalog.IndexTablePrimaryColName,
			Alg:  plan.CompressType_Lz4,
			Typ: plan.Type{
				// don't copy auto increment
				Id:    colMap[pkeyName].Typ.Id,
				Width: colMap[pkeyName].Typ.Width,
				Scale: colMap[pkeyName].Typ.Scale,
			},
			Default: &plan.Default{
				NullAbility:  false,
				Expr:         nil,
				OriginString: "",
			},
		}
		tableDef.Cols = append(tableDef.Cols, colDef)
		if spatialIndex {
			tableDef.Pkey = &PrimaryKeyDef{
				Names:       []string{catalog.IndexTablePrimaryColName},
				PkeyColName: catalog.IndexTablePrimaryColName,
			}
		}
	}

	properties := []*plan.Property{
		{
			Key:   catalog.SystemRelAttr_Kind,
			Value: catalog.SystemIndexRel,
		},
	}
	tableDef.Defs = append(tableDef.Defs, &plan.TableDef_DefType{
		Def: &plan.TableDef_DefType_Properties{
			Properties: &plan.PropertiesDef{
				Properties: properties,
			},
		}})

	indexDef.IndexName = indexName

	indexDef.IndexTableName = indexTableName
	indexDef.Parts = indexParts
	indexDef.TableExist = true
	indexDef.IndexAlgo = indexInfo.KeyType.ToString()
	indexDef.IndexAlgoTableType = ""

	if indexInfo.IndexOption != nil {
		indexDef.Comment = indexInfo.IndexOption.Comment

		params, err := buildIndexAlgoParams(indexInfo)
		if err != nil {
			return nil, nil, err
		}
		indexDef.IndexAlgoParams = params
	} else {
		indexDef.Comment = ""
		indexDef.IndexAlgoParams = ""
	}
	indexDef.IndexAlgoParams, err = catalog.AddIndexPrefixLengthsToParams(indexDef.IndexAlgoParams, indexInfo.KeyParts)
	if err != nil {
		return nil, nil, err
	}
	if !spatialIndex {
		indexDef.IndexAlgoParams, err = catalog.AddIndexKeyPartOrderToParams(indexDef.IndexAlgoParams, indexInfo.KeyParts)
		if err != nil {
			return nil, nil, err
		}
		if binaryPrefixBytesV1 && hasBinaryPrefixKeyPart(colMap, indexInfo.KeyParts) {
			indexDef.IndexAlgoParams, err = catalog.AddBinaryPrefixBytesV1EncodingToParams(indexDef.IndexAlgoParams)
			if err != nil {
				return nil, nil, err
			}
		}
	}
	return []*plan.IndexDef{indexDef}, []*TableDef{tableDef}, nil
}

// buildIvfFlatSecondIndexDef create three internal tables
//
// with the following schemas,
//
// create __mo_secondary_metadata (
//	__mo_index_key varchar,
//	__mo_index_val varhcar,
// 	primary key __mo_index_key,
// )
//
// create __mo_secondary_centroids (
//	__mo_index_centroid_version bigint,
//	__mo_index_centroid_id bigint,
//	__mo_index_centroid vecf32 or vecf64,
//	primary key (__mo_index_centroid_version, __mo_index_centroid_id),
// )
// create __mo_seconary_entries (
//	__mo_index_centroid_fk_version bigint,
//	__mo_index_centroid_fk_id bigint,
//	__mo_index_pri_col src_pk_type,
//	__mo_index_centroid_fk_entry vecf32 or vecf64,
//	primary key (__mo_index_centriod_fk_version, __mo_index_centroid_fk_id, __mo_index_pri_col)
// )

// validateIncludeColumns enforces DDL-time rules for INCLUDE columns on GPU
// vector (CAGRA / IVF-PQ) indexes. The execute-time path in
// filter_helper_gpu.go validates types lazily, so without this check a bogus
// CREATE INDEX ... INCLUDE (...) only breaks at the first INSERT. Failing up
// front gives users a clear, immediate error.
//
// Rules:
//   - each INCLUDE column must exist on the base table
//   - column type must be one the GPU FilterStore accepts: int32, int64,
//     float32, float64. VARCHAR is NOT accepted — the executor path expects a
//     pre-hashed uint64 and the DDL-side hashing pipeline is not wired in
//     yet, so reject it here until that support lands.
//   - INCLUDE columns must not duplicate each other or the indexed vector
//     column.
//   - INCLUDE must not contain the primary key column. PK predicates are
//     pushed down automatically via the reserved __mo_pk_host_id virtual
//     column (pkg/sql/plan/filter_predicate.go), which evaluates against the
//     index's host_ids array. Listing the PK as an INCLUDE column would
//     duplicate the PK values in filter_host_ for no benefit — the planner
//     would route the predicate to host_ids anyway.
func validateIncludeColumns(ctx CompilerContext,
	includeCols []*tree.UnresolvedName,
	colMap map[string]*ColDef,
	vecColName string,
	pkeyName string,
	supportedTypes []types.T) error {
	if len(includeCols) == 0 {
		return nil
	}
	supportedNames := make([]string, 0, len(supportedTypes))
	for _, typ := range supportedTypes {
		supportedNames = append(supportedNames, typ.String())
	}
	seen := make(map[string]struct{}, len(includeCols))
	for _, uc := range includeCols {
		name := uc.ColName()
		origin := uc.ColNameOrigin()
		if name == "" {
			return moerr.NewInvalidInputf(ctx.GetContext(), "INCLUDE column name cannot be empty")
		}
		if name == vecColName {
			return moerr.NewInvalidInputf(ctx.GetContext(),
				"INCLUDE column '%s' cannot be the indexed vector column", origin)
		}
		if pkeyName != "" && name == pkeyName {
			return moerr.NewInvalidInputf(ctx.GetContext(),
				"INCLUDE column '%s' must not be the primary key; "+
					"predicates on the pk are pushed down automatically via the "+
					"__mo_pk_host_id virtual column, so listing it here only "+
					"duplicates storage", origin)
		}
		if _, dup := seen[name]; dup {
			return moerr.NewInvalidInputf(ctx.GetContext(),
				"duplicate INCLUDE column '%s'", origin)
		}
		seen[name] = struct{}{}

		col, ok := colMap[name]
		if !ok {
			return moerr.NewInvalidInputf(ctx.GetContext(),
				"INCLUDE column '%s' is not exist", origin)
		}
		// Supported INCLUDE column types are declared by the index plugin
		// (catalog.Hooks.SupportedIncludeColumnTypes()) and threaded in via
		// supportedTypes — the single source of truth, not hardcoded here.
		colType := types.T(col.Typ.Id)
		supported := false
		for _, st := range supportedTypes {
			if colType == st {
				supported = true
				break
			}
		}
		if !supported {
			return moerr.NewNotSupportedf(ctx.GetContext(),
				"INCLUDE column '%s' has unsupported type %s (supported: %s)",
				origin, colType.String(), strings.Join(supportedNames, ", "))
		}
	}
	return nil
}

func getVectorIndexIncludeColumnNames(indexInfo *tree.Index) []string {
	if indexInfo == nil || indexInfo.IndexOption == nil || len(indexInfo.IndexOption.IncludeColumns) == 0 {
		return nil
	}

	names := make([]string, 0, len(indexInfo.IndexOption.IncludeColumns))
	for _, col := range indexInfo.IndexOption.IncludeColumns {
		names = append(names, col.ColName())
	}
	return names
}

func CreateIndexDef(ctx planplugin.CompilerContext, indexInfo *tree.Index,
	indexTableName, indexAlgoTableType string,
	indexParts []string, isUnique bool) (*plan.IndexDef, error) {

	// TODO: later use this function for RegularSecondaryIndex and UniqueIndex.

	indexDef := &plan.IndexDef{Visible: indexInfo.IndexOption == nil || indexInfo.IndexOption.Visible != tree.VISIBLE_TYPE_INVISIBLE}

	indexDef.IndexTableName = indexTableName
	indexDef.Parts = indexParts
	indexDef.IncludedColumns = getVectorIndexIncludeColumnNames(indexInfo)

	indexDef.Unique = isUnique
	indexDef.TableExist = true

	// Algorithm related fields
	indexDef.IndexAlgo = indexInfo.KeyType.ToString()
	indexDef.IndexAlgoTableType = indexAlgoTableType
	if indexInfo.IndexOption != nil {
		// Copy Comment as it is
		indexDef.Comment = indexInfo.IndexOption.Comment

		// Create params JSON string and set it
		params, err := buildIndexAlgoParams(indexInfo)
		if err != nil {
			return nil, err
		}
		indexDef.IndexAlgoParams = params
	} else {
		// default indexInfo.IndexOption values
		indexDef.Comment = ""
		indexDef.IndexAlgoParams = ""
		if p, ok := indexplugin.Get(indexInfo.KeyType.ToString()); ok {
			// Vector-index algorithms supply their default params via the
			// plugin (DefaultOptions). Non-vector algos miss the registry
			// and leave the empty defaults set above.
			if defaults := p.Catalog().DefaultOptions(); len(defaults) > 0 {
				params, err := catalog.IndexParamsMapToJsonString(defaults)
				if err != nil {
					return nil, err
				}
				indexDef.IndexAlgoParams = params
			}
		}

	}

	// Capture the plugin's build-time session vars (BuildSessionVars) into the
	// typed algo_params.session_vars blob so background builds (restore reindex,
	// idxcron, async create) reproduce the create-time config. Index-defining
	// knobs (kmeans_*, max_index_capacity) are NOT auto-captured here: they ride
	// flat algo_params keys written by ParamsFromTree only when explicitly set
	// in CREATE INDEX (so an unset option never pollutes algo_params).
	if ctx != nil {
		if p, ok := indexplugin.Get(catalog.ToLower(indexDef.IndexAlgo)); ok {
			if names := p.Catalog().BuildSessionVars(); len(names) > 0 {
				sv, err := compileplugin.CaptureVars(ctx.ResolveVariable, names)
				if err != nil {
					return nil, err
				}
				if len(sv) > 0 {
					flat := map[string]string{}
					if indexDef.IndexAlgoParams != "" {
						if flat, err = catalog.IndexParamsStringToMap(indexDef.IndexAlgoParams); err != nil {
							return nil, err
						}
					}
					if indexDef.IndexAlgoParams, err = catalog.IndexParamsMapToJsonStringWithSessionVars(flat, sv); err != nil {
						return nil, err
					}
				}
			}
		}
	}

	nameCount := make(map[string]int)
	if indexInfo.Name == "" {
		firstPart := indexInfo.KeyParts[0].ColName.ColName()
		nameCount[firstPart]++
		count := nameCount[firstPart]
		indexName := firstPart
		if count > 1 {
			indexName = firstPart + "_" + strconv.Itoa(count)
		}
		indexDef.IndexName = indexName
	} else {
		indexDef.IndexName = indexInfo.Name
	}

	return indexDef, nil
}

func buildTruncateTable(stmt *tree.TruncateTable, ctx CompilerContext) (*Plan, error) {
	truncateTable := &plan.TruncateTable{}

	truncateTable.Database = string(stmt.Name.SchemaName)
	if truncateTable.Database == "" {
		truncateTable.Database = ctx.DefaultDatabase()
	}
	truncateTable.Table = string(stmt.Name.ObjectName)
	obj, tableDef, err := ctx.Resolve(truncateTable.Database, truncateTable.Table, nil)
	if err != nil {
		return nil, err
	}
	if tableDef == nil {
		return nil, moerr.NewNoSuchTable(ctx.GetContext(), truncateTable.Database, truncateTable.Table)
	} else {
		if tableDef.TableType == catalog.SystemSourceRel {
			return nil, moerr.NewInternalErrorf(ctx.GetContext(), "can not truncate source '%v' ", truncateTable.Table)
		}

		// TRUNCATE has always been a silent no-op for external tables; keep that
		// for read-only ones, but a writable external table holds INSERTed data
		// the user would expect TRUNCATE to remove — reject rather than report
		// success while the stage files survive.
		if tableDef.TableType == catalog.SystemExternalRel {
			isIceberg, err := IsIcebergTableDef(ctx.GetContext(), tableDef)
			if err != nil {
				return nil, err
			}
			if isIceberg {
				return nil, moerr.NewNotSupportedf(ctx.GetContext(), "truncate Iceberg table mapping '%v'", truncateTable.Table)
			}
			if _, ok := GetWriteFilePattern(getExternParamFromTableDef(tableDef)); ok {
				return nil, moerr.NewNotSupportedf(ctx.GetContext(),
					"truncate writable external table '%v'; its files in the stage are not managed by the table", truncateTable.Table)
			}
		}

		if len(tableDef.RefChildTbls) > 0 {
			// if all children tables are self reference, we can drop the table
			if !HasFkSelfReferOnly(tableDef) {
				return nil, moerr.NewErrTruncateIllegalFK(ctx.GetContext(), truncateTable.Table)
			}
		}

		if tableDef.ViewSql != nil {
			return nil, moerr.NewNoSuchTable(ctx.GetContext(), truncateTable.Database, truncateTable.Table)
		}

		truncateTable.TableId = tableDef.TblId
		if tableDef.Fkeys != nil {
			for _, fk := range tableDef.Fkeys {
				truncateTable.ForeignTbl = append(truncateTable.ForeignTbl, fk.ForeignTbl)
			}
		}

		truncateTable.ClusterTable = &plan.ClusterTable{
			IsClusterTable: util.TableIsClusterTable(tableDef.GetTableType()),
		}

		// non-sys account can not truncate the cluster table
		accountId, err := ctx.GetAccountId()
		if err != nil {
			return nil, err
		}
		if truncateTable.GetClusterTable().GetIsClusterTable() && accountId != catalog.System_Account {
			return nil, moerr.NewInternalError(ctx.GetContext(), "only the sys account can truncate the cluster table")
		}

		if obj.PubInfo != nil {
			return nil, moerr.NewInternalErrorf(ctx.GetContext(), "can not truncate table '%v' which is published by other account", truncateTable.Table)
		}

		truncateTable.IndexTableNames = make([]string, 0)
		if tableDef.Indexes != nil {
			for _, indexdef := range tableDef.Indexes {
				if !indexdef.TableExist {
					continue
				}
				if catalog.IsRegularIndexAlgo(indexdef.IndexAlgo) ||
					catalog.IsMasterIndexAlgo(indexdef.IndexAlgo) ||
					catalog.IsFullTextIndexAlgo(indexdef.IndexAlgo) {
					truncateTable.IndexTableNames = append(truncateTable.IndexTableNames, indexdef.IndexTableName)
				} else if p, ok := indexplugin.Get(indexdef.IndexAlgo); ok {
					// Vector indexes delegate to the plugin's catalog
					// hook. HNSW/CAGRA/IVF-PQ truncate all hidden
					// tables; IVF-FLAT preserves metadata + centroids
					// (k-means model) and only drops entries.
					if p.Catalog().ShouldTruncateHiddenTable(indexdef.IndexAlgoTableType) {
						truncateTable.IndexTableNames = append(truncateTable.IndexTableNames, indexdef.IndexTableName)
					}
				}
			}
		}
	}

	return &Plan{
		Plan: &plan.Plan_Ddl{
			Ddl: &plan.DataDefinition{
				DdlType: plan.DataDefinition_TRUNCATE_TABLE,
				Definition: &plan.DataDefinition_TruncateTable{
					TruncateTable: truncateTable,
				},
			},
		},
	}, nil
}

func buildDropTable(stmt *tree.DropTable, ctx CompilerContext) (*Plan, error) {
	if len(stmt.Names) == 1 {
		dropTable, err := buildDropTableSingle(stmt.IfExists, stmt.Temporary, stmt.Names[0], ctx)
		if err != nil {
			return nil, err
		}
		return &Plan{
			Plan: &plan.Plan_Ddl{
				Ddl: &plan.DataDefinition{
					DdlType: plan.DataDefinition_DROP_TABLE,
					Definition: &plan.DataDefinition_DropTable{
						DropTable: dropTable,
					},
				},
			},
		}, nil
	}

	dropTable := &plan.DropTable{
		IfExists: stmt.IfExists,
		Tables:   make([]*plan.DropTable, 0, len(stmt.Names)),
	}
	for _, name := range stmt.Names {
		entry, err := buildDropTableSingle(stmt.IfExists, stmt.Temporary, name, ctx)
		if err != nil {
			return nil, err
		}
		dropTable.Tables = append(dropTable.Tables, entry)
	}
	return &Plan{
		Plan: &plan.Plan_Ddl{
			Ddl: &plan.DataDefinition{
				DdlType: plan.DataDefinition_DROP_TABLE,
				Definition: &plan.DataDefinition_DropTable{
					DropTable: dropTable,
				},
			},
		},
	}, nil
}

func buildDropTableSingle(ifExists bool, temporary bool, name *tree.TableName, ctx CompilerContext) (*plan.DropTable, error) {
	dropTable := &plan.DropTable{
		IfExists: ifExists,
	}

	dropTable.Database = string(name.SchemaName)
	// If the database name is empty, attempt to get default database name
	if dropTable.Database == "" {
		dropTable.Database = ctx.DefaultDatabase()
	}
	// If the final database name is still empty, return an error
	if dropTable.Database == "" {
		return nil, moerr.NewNoDB(ctx.GetContext())
	}

	dropTable.Table = string(name.ObjectName)

	obj, tableDef, err := ctx.Resolve(dropTable.Database, dropTable.Table, nil)
	if err != nil {
		return nil, err
	}

	// DROP TEMPORARY TABLE must never fall through to a same-named permanent
	// table. Resolve prefers a session temporary table when one exists, so a
	// non-temporary result means that the requested temporary table is absent.
	if tableDef == nil || (temporary && !tableDef.IsTemporary) {
		if !dropTable.IfExists {
			if temporary {
				return nil, moerr.NewErrDropNonExistsTable(ctx.GetContext(), dropTable.Database, dropTable.Table)
			}
			return nil, moerr.NewNoSuchTable(ctx.GetContext(), dropTable.Database, dropTable.Table)
		}
		return dropTable, nil
	}

	if obj.PubInfo != nil {
		return nil, moerr.NewInternalErrorf(ctx.GetContext(), "can not drop subscription table %s", dropTable.Table)
	}

	enabled, err := IsForeignKeyChecksEnabled(ctx)
	if err != nil {
		return nil, err
	}
	if enabled && len(tableDef.RefChildTbls) > 0 {
		// if all children tables are self reference, we can drop the table
		if !HasFkSelfReferOnly(tableDef) {
			return nil, moerr.NewInternalErrorf(ctx.GetContext(), "can not drop table '%v' referenced by some foreign key constraint", dropTable.Table)
		}
	}

	isView := (tableDef.ViewSql != nil)
	dropTable.IsView = isView
	if isView {
		if !dropTable.IfExists {
			// drop table v0, v0 is view
			return nil, moerr.NewNoSuchTable(ctx.GetContext(), dropTable.Database, dropTable.Table)
		}
		// drop table if exists v0, v0 is view
		dropTable.Table = ""
		dropTable.TableDef = nil
		return dropTable, nil
	}

	// Can not use drop table to drop sequence.
	if tableDef.TableType == catalog.SystemSequenceRel {
		if !dropTable.IfExists {
			return nil, moerr.NewInternalError(ctx.GetContext(), "Should use 'drop sequence' to drop a sequence")
		}
		// If exists, don't drop anything.
		dropTable.Table = ""
		dropTable.TableDef = nil
		return dropTable, nil
	}

	dropTable.ClusterTable = &plan.ClusterTable{
		IsClusterTable: util.TableIsClusterTable(tableDef.GetTableType()),
	}

	// non-sys account can not drop the cluster table
	accountId, err := ctx.GetAccountId()
	if err != nil {
		return nil, err
	}
	if dropTable.GetClusterTable().GetIsClusterTable() && accountId != catalog.System_Account {
		return nil, moerr.NewInternalError(ctx.GetContext(), "only the sys account can drop the cluster table")
	}

	ignore := false
	val := ctx.GetContext().Value(defines.IgnoreForeignKey{})
	if val != nil {
		ignore = val.(bool)
	}

	dropTable.TableId = tableDef.TblId
	if tableDef.Fkeys != nil && !ignore {
		for _, fk := range tableDef.Fkeys {
			if fk.ForeignTbl == 0 {
				continue
			}
			dropTable.ForeignTbl = append(dropTable.ForeignTbl, fk.ForeignTbl)
		}
	}

	// collect child tables that needs remove fk relationships
	// with the table
	if tableDef.RefChildTbls != nil && !ignore {
		for _, childTbl := range tableDef.RefChildTbls {
			if childTbl == 0 {
				continue
			}
			dropTable.FkChildTblsReferToMe = append(dropTable.FkChildTblsReferToMe, childTbl)
		}
	}

	dropTable.IndexTableNames = make([]string, 0)
	if tableDef.Indexes != nil {
		for _, indexdef := range tableDef.Indexes {
			if indexdef.TableExist {
				dropTable.IndexTableNames = append(dropTable.IndexTableNames, indexdef.IndexTableName)
			}
		}
	}

	dropTable.TableDef = tableDef
	if !tableDef.IsTemporary {
		dropTable.UpdateFkSqls = []string{getSqlForDeleteTable(dropTable.Database, dropTable.Table)}
	}
	return dropTable, nil
}

func buildDropView(stmt *tree.DropView, ctx CompilerContext) (*Plan, error) {
	dropTable := &plan.DropTable{
		IfExists: stmt.IfExists,
	}
	if len(stmt.Names) != 1 {
		return nil, moerr.NewNotSupportedf(ctx.GetContext(), "drop multiple (%d) view", len(stmt.Names))
	}

	dropTable.Database = string(stmt.Names[0].SchemaName)

	// If the database name is empty, attempt to get default database name
	if dropTable.Database == "" {
		dropTable.Database = ctx.DefaultDatabase()
	}
	// If the final database name is still empty, return an error
	if dropTable.Database == "" {
		return nil, moerr.NewNoDB(ctx.GetContext())
	}

	dropTable.Table = string(stmt.Names[0].ObjectName)

	obj, tableDef, err := ctx.Resolve(dropTable.Database, dropTable.Table, nil)
	if err != nil {
		return nil, err
	}
	if tableDef == nil {
		if !dropTable.IfExists {
			return nil, moerr.NewBadView(ctx.GetContext(), dropTable.Database, dropTable.Table)
		}
	} else {
		if tableDef.ViewSql == nil {
			if !dropTable.IfExists {
				return nil, moerr.NewBadView(ctx.GetContext(), dropTable.Database, dropTable.Table)
			}
			// DROP VIEW IF EXISTS must not target a same-named base table.
			// An empty table name is the established DropTable executor no-op.
			dropTable.Table = ""
		}
		if tableDef.ViewSql != nil && obj.PubInfo != nil {
			return nil, moerr.NewInternalError(ctx.GetContext(), "cannot drop view in subscription database")
		}
	}
	dropTable.IsView = true

	return &Plan{
		Plan: &plan.Plan_Ddl{
			Ddl: &plan.DataDefinition{
				DdlType: plan.DataDefinition_DROP_TABLE,
				Definition: &plan.DataDefinition_DropTable{
					DropTable: dropTable,
				},
			},
		},
	}, nil
}

func buildCreateDatabase(stmt *tree.CreateDatabase, ctx CompilerContext) (*Plan, error) {

	createDB := &plan.CreateDatabase{
		IfNotExists: stmt.IfNotExists,
		Database:    string(stmt.Name),
	}

	if stmt.SubscriptionOption != nil {
		accName := string(stmt.SubscriptionOption.From)
		pubName := string(stmt.SubscriptionOption.Publication)
		subName := string(stmt.Name)
		if err := ctx.CheckSubscriptionValid(subName, accName, pubName); err != nil {
			return nil, err
		}
		createDB.SubscriptionOption = &plan.SubscriptionOption{
			From:        string(stmt.SubscriptionOption.From),
			Publication: string(stmt.SubscriptionOption.Publication),
		}
	}
	createDB.Sql = stmt.Sql
	if createDB.Sql == "" {
		createDB.Sql = tree.String(stmt, dialect.MYSQL)
	}

	return &Plan{
		Plan: &plan.Plan_Ddl{
			Ddl: &plan.DataDefinition{
				DdlType: plan.DataDefinition_CREATE_DATABASE,
				Definition: &plan.DataDefinition_CreateDatabase{
					CreateDatabase: createDB,
				},
			},
		},
	}, nil
}

func buildDropDatabase(stmt *tree.DropDatabase, ctx CompilerContext) (*Plan, error) {
	dropDB := &plan.DropDatabase{
		IfExists: stmt.IfExists,
		Database: string(stmt.Name),
	}
	if publishing, err := ctx.IsPublishing(dropDB.Database); err != nil {
		return nil, err
	} else if publishing {
		return nil, moerr.NewInternalErrorf(ctx.GetContext(), "can not drop database '%v' which is publishing", dropDB.Database)
	}

	if ctx.DatabaseExists(string(stmt.Name), nil) {
		databaseId, err := ctx.GetDatabaseId(string(stmt.Name), nil)
		if err != nil {
			return nil, err
		}
		dropDB.DatabaseId = databaseId

		// check foreign keys exists or not
		enabled, err := IsForeignKeyChecksEnabled(ctx)
		if err != nil {
			return nil, err
		}
		if enabled {
			dropDB.CheckFKSql = getSqlForCheckHasDBRefersTo(dropDB.Database)
		}
	}

	dropDB.UpdateFkSql = getSqlForDeleteDB(dropDB.Database)

	return &Plan{
		Plan: &plan.Plan_Ddl{
			Ddl: &plan.DataDefinition{
				DdlType: plan.DataDefinition_DROP_DATABASE,
				Definition: &plan.DataDefinition_DropDatabase{
					DropDatabase: dropDB,
				},
			},
		},
	}, nil
}

// In MySQL, the CREATE INDEX syntax can only create one index instance at a time
func buildCreateIndex(stmt *tree.CreateIndex, ctx CompilerContext) (*Plan, error) {
	createIndex := &plan.CreateIndex{}
	if len(stmt.Table.SchemaName) == 0 {
		createIndex.Database = ctx.DefaultDatabase()
	} else {
		createIndex.Database = string(stmt.Table.SchemaName)
	}
	// check table
	tableName := string(stmt.Table.ObjectName)
	obj, tableDef, err := ctx.Resolve(createIndex.Database, tableName, nil)
	if err != nil {
		return nil, err
	}
	if tableDef == nil {
		return nil, moerr.NewNoSuchTable(ctx.GetContext(), createIndex.Database, tableName)
	}
	if err := checkCreateIndexTableType(ctx.GetContext(), tableDef); err != nil {
		return nil, err
	}
	if obj.PubInfo != nil {
		return nil, moerr.NewInternalError(ctx.GetContext(), "cannot create index in subscription database")
	}
	// check index
	indexName := string(stmt.Name)
	for _, def := range tableDef.Indexes {
		if sameIndexName(def.IndexName, indexName) {
			return nil, moerr.NewDuplicateKey(ctx.GetContext(), indexName)
		}
	}
	// build index
	var ftIdx *tree.FullTextIndex
	var uIdx *tree.UniqueIndex
	var sIdx *tree.Index
	switch stmt.IndexCat {
	case tree.INDEX_CATEGORY_UNIQUE:
		uIdx = &tree.UniqueIndex{
			Name:        indexName,
			KeyParts:    stmt.KeyParts,
			IndexOption: stmt.IndexOption,
		}
	case tree.INDEX_CATEGORY_NONE:
		sIdx = &tree.Index{
			Name:        indexName,
			KeyParts:    stmt.KeyParts,
			IndexOption: stmt.IndexOption,
			KeyType:     stmt.IndexOption.IType,
		}
	case tree.INDEX_CATEGORY_FULLTEXT:
		ftIdx = &tree.FullTextIndex{
			Name:        indexName,
			KeyParts:    stmt.KeyParts,
			IndexOption: stmt.IndexOption,
		}
	case tree.INDEX_CATEGORY_FULLTEXT2:
		ftIdx = &tree.FullTextIndex{
			Name:        indexName,
			KeyParts:    stmt.KeyParts,
			IndexOption: stmt.IndexOption,
			IsV2:        true,
		}
	case tree.INDEX_CATEGORY_SPATIAL:
		keyType := tree.INDEX_TYPE_RTREE
		if stmt.IndexOption != nil && stmt.IndexOption.IType != tree.INDEX_TYPE_INVALID {
			if stmt.IndexOption.IType != tree.INDEX_TYPE_RTREE {
				return nil, moerr.NewNotSupported(ctx.GetContext(), "SPATIAL INDEX only supports USING RTREE")
			}
			keyType = stmt.IndexOption.IType
		}
		sIdx = &tree.Index{
			Name:        indexName,
			KeyParts:    stmt.KeyParts,
			IndexOption: stmt.IndexOption,
			KeyType:     keyType,
		}
	default:
		return nil, moerr.NewNotSupportedf(ctx.GetContext(), "statement: '%v'", tree.String(stmt, dialect.MYSQL))
	}
	// The logical parent must own the index identity before each child
	// receives its physical backing table. Use the same replay and locking
	// path as ALTER TABLE ADD INDEX, as for standalone DROP INDEX.
	if isPartitionedTableDef(tableDef) {
		var def tree.TableDef
		switch {
		case uIdx != nil:
			uIdx.Empty = true
			def = uIdx
		case ftIdx != nil:
			ftIdx.Empty = true
			def = ftIdx
		default:
			def = sIdx
		}
		alter := &tree.AlterTable{
			Table: stmt.Table,
			Options: tree.AlterTableOptions{
				&tree.AlterOptionAdd{Def: def},
			},
		}
		return buildAlterTable(alter, ctx)
	}
	colMap := make(map[string]*ColDef)
	for _, col := range tableDef.Cols {
		colMap[col.Name] = col
	}

	// Check whether the composite primary key column is included
	if tableDef.Pkey != nil && tableDef.Pkey.CompPkeyCol != nil {
		colMap[tableDef.Pkey.CompPkeyCol.Name] = tableDef.Pkey.CompPkeyCol
	}

	// index.TableDef.Defs store info of index need to be modified
	// index.IndexTables store index table need to be created
	oriPriKeyName := getTablePriKeyName(tableDef.Pkey)
	createIndex.OriginTablePrimaryKey = oriPriKeyName

	indexInfo := &plan.CreateTable{TableDef: &TableDef{}}
	if uIdx != nil {
		collations, _ := declaredColumnCollations(ctx.GetContext(), tableDef)
		if err := buildUniqueIndexTable(indexInfo, []*tree.UniqueIndex{uIdx}, colMap, oriPriKeyName, uniqueIndexEncoding{columnCollations: collations}, ctx); err != nil {
			return nil, err
		}
		createIndex.TableExist = true
	}
	if ftIdx != nil {
		if err := buildFullTextIndexTable(indexInfo, []*tree.FullTextIndex{ftIdx}, colMap, tableDef.Indexes, oriPriKeyName, ctx); err != nil {
			return nil, err
		}
		createIndex.TableExist = true
	}
	if sIdx != nil {
		if err := buildSecondaryIndexDef(indexInfo, []*tree.Index{sIdx}, colMap, tableDef.Indexes, oriPriKeyName, nil, ctx); err != nil {
			return nil, err
		}
		createIndex.TableExist = true
	}
	createIndex.Index = indexInfo
	createIndex.Table = tableName
	createIndex.TableDef = tableDef

	return &Plan{
		Plan: &plan.Plan_Ddl{
			Ddl: &plan.DataDefinition{
				DdlType: plan.DataDefinition_CREATE_INDEX,
				Definition: &plan.DataDefinition_CreateIndex{
					CreateIndex: createIndex,
				},
			},
		},
	}, nil
}

func checkCreateIndexTableType(ctx context.Context, tableDef *TableDef) error {
	if tableDef.TableType == catalog.SystemExternalRel {
		isIceberg, err := IsIcebergTableDef(ctx, tableDef)
		if err != nil {
			return err
		}
		if isIceberg {
			return moerr.NewInvalidInput(ctx, "cannot create index on Iceberg table mapping")
		}
		return moerr.NewInvalidInput(ctx, "cannot create index on external table")
	}
	return nil
}

func rejectExternalTableInlineIndexes(ctx context.Context, stmt *tree.CreateTable) error {
	for _, item := range stmt.Defs {
		switch def := item.(type) {
		case *tree.ColumnTableDef:
			for _, attr := range def.Attributes {
				switch attr.(type) {
				case *tree.AttributePrimaryKey, *tree.AttributeKey, *tree.AttributeUnique, *tree.AttributeUniqueKey:
					return moerr.NewInvalidInput(ctx, "cannot create index on external table")
				}
			}
		case *tree.PrimaryKeyIndex, *tree.Index, *tree.UniqueIndex, *tree.FullTextIndex:
			return moerr.NewInvalidInput(ctx, "cannot create index on external table")
		}
	}
	return nil
}

func buildDropIndex(stmt *tree.DropIndex, ctx CompilerContext) (*Plan, error) {
	dropIndex := &plan.DropIndex{}
	if len(stmt.TableName.SchemaName) == 0 {
		dropIndex.Database = ctx.DefaultDatabase()
	} else {
		dropIndex.Database = string(stmt.TableName.SchemaName)
	}

	// If the final database name is still empty, return an error
	if dropIndex.Database == "" {
		return nil, moerr.NewNoDB(ctx.GetContext())
	}

	// check table
	dropIndex.Table = string(stmt.TableName.ObjectName)
	obj, tableDef, err := ctx.Resolve(dropIndex.Database, dropIndex.Table, nil)
	if err != nil {
		return nil, err
	}
	if tableDef == nil {
		return nil, moerr.NewNoSuchTable(ctx.GetContext(), dropIndex.Database, dropIndex.Table)
	}

	if obj.PubInfo != nil {
		return nil, moerr.NewInternalError(ctx.GetContext(), "cannot drop index in subscription database")
	}

	// check index
	var found bool
	dropIndex.IndexName, found = resolveIndexName(tableDef.Indexes, string(stmt.Name))
	if !found {
		if stmt.IfExists {
			// An empty index name represents the no-op path for DROP INDEX IF EXISTS.
			dropIndex.IndexName = ""
		} else {
			return nil, moerr.NewInternalErrorf(ctx.GetContext(), "not found index: %s", dropIndex.IndexName)
		}
	}

	// LOWER expression indexes own a private stored generated column and
	// require the COPY alter path. Partitioned tables must replay the index
	// drop across the parent and every physical partition via ALTER TABLE
	// instead of calling UpdateConstraint on the combined parent relation.
	if found && (hasLowerIndex(tableDef, dropIndex.IndexName) || isPartitionedTableDef(tableDef)) {
		alter := &tree.AlterTable{
			Table: stmt.TableName,
			Options: tree.AlterTableOptions{
				&tree.AlterOptionDrop{Typ: tree.AlterTableDropIndex, Name: tree.Identifier(dropIndex.IndexName)},
			},
		}
		return buildAlterTable(alter, ctx)
	}

	return &Plan{
		Plan: &plan.Plan_Ddl{
			Ddl: &plan.DataDefinition{
				DdlType: plan.DataDefinition_DROP_INDEX,
				Definition: &plan.DataDefinition_DropIndex{
					DropIndex: dropIndex,
				},
			},
		},
	}, nil
}

// Get tabledef(col, viewsql, properties) for alterview.
func buildAlterView(stmt *tree.AlterView, ctx CompilerContext) (*Plan, error) {
	viewName := string(stmt.Name.ObjectName)
	alterView := &plan.AlterView{
		IfExists: stmt.IfExists,
		TableDef: &plan.TableDef{
			Name: viewName,
		},
	}
	// get database name
	if len(stmt.Name.SchemaName) == 0 {
		alterView.Database = ""
	} else {
		alterView.Database = string(stmt.Name.SchemaName)
	}
	if alterView.Database == "" {
		alterView.Database = ctx.DefaultDatabase()
	}

	// step 1: check the view exists or not
	obj, oldViewDef, err := ctx.Resolve(alterView.Database, viewName, nil)
	if err != nil {
		return nil, err
	}
	if oldViewDef == nil {
		if !alterView.IfExists {
			return nil, moerr.NewBadView(ctx.GetContext(),
				alterView.Database,
				viewName)
		}
	} else {
		if obj.PubInfo != nil {
			return nil, moerr.NewInternalError(ctx.GetContext(), "cannot alter view in subscription database")
		}
		if oldViewDef.ViewSql == nil {
			return nil, moerr.NewBadView(ctx.GetContext(),
				alterView.Database,
				viewName)
		}
	}

	// step 2: generate new view def
	ctx.SetBuildingAlterView(true, alterView.Database, viewName)
	// restore
	defer func() {
		ctx.SetBuildingAlterView(false, "", "")
	}()
	tableDef, err := genViewTableDef(ctx, stmt.AsSource, stmt.ColNames)
	if err != nil {
		return nil, err
	}

	alterView.TableDef.Cols = tableDef.Cols
	alterView.TableDef.ViewSql = tableDef.ViewSql
	alterView.TableDef.Defs = tableDef.Defs

	return &Plan{
		Plan: &plan.Plan_Ddl{
			Ddl: &plan.DataDefinition{
				DdlType: plan.DataDefinition_ALTER_VIEW,
				Definition: &plan.DataDefinition_AlterView{
					AlterView: alterView,
				},
			},
		},
	}, nil
}

func buildRenameTable(stmt *tree.RenameTable, ctx CompilerContext) (*Plan, error) {

	type renamedInfo struct {
		objRef   *ObjectRef
		tableDef *TableDef
	}
	alterTables := stmt.AlterTables
	renameTables := make([]*plan.AlterTable, 0)
	removed := make(map[string]bool)
	nameMapping := make(map[string]*renamedInfo)
	for _, alterTable := range alterTables {
		schemaName, tableName := string(alterTable.Table.Schema()), string(alterTable.Table.Name())
		if schemaName == "" {
			schemaName = ctx.DefaultDatabase()
		}
		srcKey := schemaName + "." + tableName
		var objRef *ObjectRef
		var tableDef *TableDef
		var err error
		if info, ok := nameMapping[srcKey]; ok {
			objRef = info.objRef
			tableDef = DeepCopyTableDef(info.tableDef, true)
			tableDef.Name = tableName
		} else if removed[srcKey] {
			return nil, moerr.NewNoSuchTable(ctx.GetContext(), schemaName, tableName)
		} else {
			objRef, tableDef, err = ctx.Resolve(schemaName, tableName, nil)
			if err != nil {
				return nil, err
			}
		}
		if tableDef == nil {
			return nil, moerr.NewNoSuchTable(ctx.GetContext(), schemaName, tableName)
		}

		if tableDef.IsTemporary {
			return nil, moerr.NewNYI(ctx.GetContext(), "alter table for temporary table")
		}

		if tableDef.ViewSql != nil {
			return nil, moerr.NewInternalError(ctx.GetContext(), "you should use alter view statemnt for View")
		}
		if objRef.PubInfo != nil {
			return nil, moerr.NewInternalError(ctx.GetContext(), "cannot alter table in subscription database")
		}
		isClusterTable := util.TableIsClusterTable(tableDef.GetTableType())
		accountId, err := ctx.GetAccountId()
		if err != nil {
			return nil, err
		}
		if isClusterTable && accountId != catalog.System_Account {
			return nil, moerr.NewInternalError(ctx.GetContext(), "only the sys account can alter the cluster table")
		}

		alterTablePlan := &plan.AlterTable{
			Actions:        make([]*plan.AlterTable_Action, len(alterTable.Options)),
			AlgorithmType:  plan.AlterTable_INPLACE,
			Database:       schemaName,
			TableDef:       tableDef,
			IsClusterTable: util.TableIsClusterTable(tableDef.GetTableType()),
		}

		var updateSqls []string
		for i, option := range alterTable.Options {
			switch opt := option.(type) {
			case *tree.AlterOptionTableName:
				oldName := tableName
				newName := string(opt.Name.ToTableName().ObjectName)
				dstKey := schemaName + "." + newName
				if oldName != newName {
					if _, ok := nameMapping[dstKey]; ok {
						return nil, moerr.NewTableAlreadyExists(ctx.GetContext(), newName)
					}
					if !removed[dstKey] {
						_, existDef, err := ctx.Resolve(schemaName, newName, nil)
						if err != nil {
							return nil, err
						}
						if existDef != nil {
							return nil, moerr.NewTableAlreadyExists(ctx.GetContext(), newName)
						}
					}
				}
				alterTablePlan.Actions[i] = &plan.AlterTable_Action{
					Action: &plan.AlterTable_Action_AlterName{
						AlterName: &plan.AlterTableName{
							OldName: oldName,
							NewName: newName,
						},
					},
				}
				if !IsFkBannedDatabase(schemaName) {
					updateSqls = append(updateSqls, getSqlForRenameTable(schemaName, oldName, newName)...)
				}
				delete(nameMapping, srcKey)
				removed[srcKey] = true
				nameMapping[dstKey] = &renamedInfo{objRef: objRef, tableDef: tableDef}
				delete(removed, dstKey)

			default:
				return nil, moerr.NewNotSupportedf(ctx.GetContext(), "statement: '%v'", tree.String(stmt, dialect.MYSQL))
			}
			alterTablePlan.UpdateFkSqls = updateSqls
		}
		renameTables = append(renameTables, alterTablePlan)
	}

	return &Plan{
		Plan: &plan.Plan_Ddl{
			Ddl: &plan.DataDefinition{
				DdlType: plan.DataDefinition_RENAME_TABLE,
				Definition: &plan.DataDefinition_RenameTable{
					RenameTable: &plan.RenameTable{
						AlterTables: renameTables,
					},
				},
			},
		},
	}, nil
}

func formatTreeNode(opt tree.NodeFormatter) string {
	// get callsite
	ft := tree.NewFmtCtx(dialect.MYSQL, tree.WithQuoteString(true))
	opt.Format(ft)
	return ft.String()
}

func finalAlterCheckEnforcement(options []tree.AlterTableOption, start int, name string) bool {
	final := false
	for _, option := range options[start:] {
		check, ok := option.(*tree.AlterOptionAlterCheck)
		if ok && sqlcompat.EqualFold(string(check.Name), name) {
			final = check.Enforce
		}
	}
	return final
}

func buildAlterTableInplace(stmt *tree.AlterTable, ctx CompilerContext, ref *ObjectRef, tableDef *TableDef, databaseName string) (*Plan, error) {
	tableName := string(stmt.Table.ObjectName)

	if tableDef.IsTemporary {
		tableDef = DeepCopyTableDef(tableDef, true)
		tableDef.Name = tableName
	}

	alterTable := &plan.AlterTable{
		Actions:        make([]*plan.AlterTable_Action, len(stmt.Options)),
		AlgorithmType:  plan.AlterTable_INPLACE,
		Database:       databaseName,
		TableDef:       tableDef,
		IsClusterTable: util.TableIsClusterTable(tableDef.GetTableType()),
		RawSQL:         FormatAlterTableReplaySQL(stmt),
	}
	colMap := make(map[string]*ColDef)
	for _, col := range tableDef.Cols {
		colMap[col.Name] = col
	}
	// Check whether the composite primary key column is included
	if tableDef.Pkey != nil && tableDef.Pkey.CompPkeyCol != nil {
		colMap[tableDef.Pkey.CompPkeyCol.Name] = tableDef.Pkey.CompPkeyCol
	}
	unsupportedErrFmt := "unsupported alter option in inplace mode: %s"

	columnCollations, tableDefault := declaredColumnCollations(ctx.GetContext(), tableDef)
	if slices.ContainsFunc(stmt.Options, func(option tree.AlterTableOption) bool {
		switch opt := option.(type) {
		case *tree.AlterTableRenameColumnClause:
			return true
		case *tree.AlterTableModifyColumnClause:
			return columnCollationAttribute(opt.NewColumn.Attributes) != "" ||
				columnCollations[opt.NewColumn.Name.ColName()] != ""
		}
		return false
	}) {
		// Recover against the original ordinals, types and SQL spelling
		// before any clause changes the replacement definition.
		source, err := tableDefForSchemaReplay(ctx, tableDef)
		if err != nil {
			return nil, err
		}
		alterTable.CopyTableDef = DeepCopyTableDef(source, true)
	}
	var refreshCreateSQL bool
	var detectSqls []string
	var updateSqls []string
	// Each clause sees all preceding changes, including pending ADDs. Keep
	// the original table and individual ADD payloads immutable for execution.
	indexes := slices.Clone(tableDef.Indexes)
	for i, option := range stmt.Options {
		switch opt := option.(type) {
		case *tree.AlterOptionDrop:
			alterTableDrop := new(plan.AlterTableDrop)
			// lower case
			constraintName := string(opt.Name)
			if constraintNameAreWhiteSpaces(constraintName) {
				return nil, moerr.NewInternalErrorf(
					ctx.GetContext(),
					"Can't DROP '%s'; check that column/key exists",
					constraintName,
				)
			}
			alterTableDrop.Name = constraintName
			name_not_found := true
			switch opt.Typ {
			case tree.AlterTableDropIndex, tree.AlterTableDropKey:
				alterTableDrop.Typ = plan.AlterTableDrop_INDEX
				var found bool
				indexes, alterTableDrop.Name, found = dropInplaceIndex(indexes, constraintName)
				name_not_found = !found
			case tree.AlterTableDropForeignKey:
				alterTableDrop.Typ = plan.AlterTableDrop_FOREIGN_KEY
				for _, fk := range tableDef.Fkeys {
					if fk.Name == constraintName {
						name_not_found = false
						updateSqls = append(
							updateSqls,
							getSqlForDeleteConstraint(
								databaseName,
								tableName,
								constraintName,
							),
						)
						break
					}
				}
			default:
				return nil, moerr.NewInternalErrorf(
					ctx.GetContext(),
					unsupportedErrFmt,
					formatTreeNode(opt),
				)
			}
			if name_not_found {
				return nil, moerr.NewInternalErrorf(
					ctx.GetContext(),
					"Can't DROP '%s'; check that column/key exists",
					constraintName,
				)
			}
			alterTable.Actions[i] = &plan.AlterTable_Action{
				Action: &plan.AlterTable_Action_Drop{
					Drop: alterTableDrop,
				},
			}

		case *tree.AlterOptionAdd:
			switch def := opt.Def.(type) {
			case *tree.ForeignKey:
				if err := adjustConstraintName(ctx.GetContext(), def); err != nil {
					return nil, err
				}

				fkData, err := getForeignKeyData(ctx, databaseName, tableDef, def)
				if err != nil {
					return nil, err
				}
				alterTable.Actions[i] = &plan.AlterTable_Action{
					Action: &plan.AlterTable_Action_AddFk{
						AddFk: &plan.AlterTableAddFk{
							DbName:    fkData.ParentDbName,
							TableName: fkData.ParentTableName,
							Cols:      fkData.Cols.Cols,
							Fkey:      fkData.Def,
						},
					},
				}
				// for new fk in this alter table, the data in the table must
				// be checked to confirm that it is compliant with foreign key constraints.
				if fkData.IsSelfRefer {
					// fk self refer.
					// check columns of fk self refer are valid
					err = checkFkColsAreValid(ctx, fkData, tableDef)
					if err != nil {
						return nil, err
					}
					sqls, err := genSqlsForCheckFKSelfRefer(
						ctx.GetContext(),
						databaseName,
						tableDef.Name,
						tableDef.Cols,
						[]*plan.ForeignKeyDef{fkData.Def},
					)
					if err != nil {
						return nil, err
					}
					detectSqls = append(detectSqls, sqls...)
				} else {
					// get table def of parent table
					_, parentTableDef, err := ctx.Resolve(
						fkData.ParentDbName,
						fkData.ParentTableName,
						nil,
					)
					if err != nil {
						return nil, err
					}
					if parentTableDef == nil {
						return nil, moerr.NewNoSuchTable(
							ctx.GetContext(),
							fkData.ParentDbName,
							fkData.ParentTableName,
						)
					}
					sql, err := genSqlForCheckFKConstraints(
						ctx.GetContext(),
						fkData.Def,
						databaseName, tableDef.Name, tableDef.Cols,
						fkData.ParentDbName,
						fkData.ParentTableName,
						parentTableDef.Cols,
					)
					if err != nil {
						return nil, err
					}
					detectSqls = append(detectSqls, sql)
				}
				if !IsFkBannedDatabase(databaseName) {
					updateSqls = append(updateSqls, fkData.UpdateSql)
				}
			case *tree.UniqueIndex:
				if err := checkCreateIndexTableType(ctx.GetContext(), tableDef); err != nil {
					return nil, err
				}
				if err := checkIndexKeypartSupportability(
					ctx.GetContext(),
					def.KeyParts,
				); err != nil {
					return nil, err
				}

				indexName := def.GetIndexName()
				constrNames := map[string]bool{}
				// Check not empty constraint name whether is duplicated.
				for _, idx := range indexes {
					nameLower := sqlcompat.ToLower(idx.IndexName)
					constrNames[nameLower] = true
				}
				if err := checkDuplicateConstraint(
					constrNames,
					indexName,
					false,
					ctx.GetContext(),
				); err != nil {
					return nil, err
				}
				if len(indexName) == 0 {
					// set empty constraint names(index and unique index)
					setEmptyUniqueIndexName(constrNames, def)
				}

				oriPriKeyName := getTablePriKeyName(tableDef.Pkey)
				indexInfo := &plan.CreateTable{TableDef: &TableDef{}}
				if err := buildUniqueIndexTable(
					indexInfo,
					[]*tree.UniqueIndex{def},
					colMap,
					oriPriKeyName,
					uniqueIndexEncoding{columnCollations: columnCollations},
					ctx,
				); err != nil {
					return nil, err
				}

				indexes = append(indexes, indexInfo.TableDef.Indexes...)
				alterTable.Actions[i] = &plan.AlterTable_Action{
					Action: &plan.AlterTable_Action_AddIndex{
						AddIndex: &plan.AlterTableAddIndex{
							DbName:                databaseName,
							TableName:             tableName,
							OriginTablePrimaryKey: oriPriKeyName,
							IndexInfo:             indexInfo,
							IndexTableExist:       true,
						},
					},
				}
			case *tree.FullTextIndex:
				if err := checkCreateIndexTableType(ctx.GetContext(), tableDef); err != nil {
					return nil, err
				}
				if err := checkIndexKeypartSupportability(
					ctx.GetContext(),
					def.KeyParts,
				); err != nil {
					return nil, err
				}

				indexName := def.Name
				constrNames := map[string]bool{}
				// Check not empty constraint name whether is duplicated.
				for _, idx := range indexes {
					nameLower := sqlcompat.ToLower(idx.IndexName)
					constrNames[nameLower] = true
				}

				if err := checkDuplicateConstraint(
					constrNames,
					indexName,
					false,
					ctx.GetContext(),
				); err != nil {
					return nil, err
				}

				if len(indexName) == 0 {
					// set empty constraint names(index and unique index)
					setEmptyFullTextIndexName(constrNames, def)
				}

				oriPriKeyName := getTablePriKeyName(tableDef.Pkey)
				indexInfo := &plan.CreateTable{TableDef: &TableDef{}}
				if err := buildFullTextIndexTable(
					indexInfo,
					[]*tree.FullTextIndex{def},
					colMap,
					indexes,
					oriPriKeyName,
					ctx,
				); err != nil {
					return nil, err
				}

				indexes = append(indexes, indexInfo.TableDef.Indexes...)
				alterTable.Actions[i] = &plan.AlterTable_Action{
					Action: &plan.AlterTable_Action_AddIndex{
						AddIndex: &plan.AlterTableAddIndex{
							DbName:                databaseName,
							TableName:             tableName,
							OriginTablePrimaryKey: oriPriKeyName,
							IndexInfo:             indexInfo,
							IndexTableExist:       true,
						},
					},
				}
			case *tree.Index:
				if err := checkCreateIndexTableType(ctx.GetContext(), tableDef); err != nil {
					return nil, err
				}
				if err := checkIndexKeypartSupportability(
					ctx.GetContext(),
					def.KeyParts,
				); err != nil {
					return nil, err
				}

				indexName := def.Name

				constrNames := map[string]bool{}
				// Check not empty constraint name whether is duplicated.
				for _, idx := range indexes {
					nameLower := sqlcompat.ToLower(idx.IndexName)
					constrNames[nameLower] = true
				}

				if err := checkDuplicateConstraint(
					constrNames,
					indexName,
					false,
					ctx.GetContext(),
				); err != nil {
					return nil, err
				}

				if len(indexName) == 0 {
					// set empty constraint names(index and unique index)
					setEmptyIndexName(constrNames, def)
				}

				oriPriKeyName := getTablePriKeyName(tableDef.Pkey)

				indexInfo := &plan.CreateTable{TableDef: &TableDef{}}
				if err := buildSecondaryIndexDef(
					indexInfo,
					[]*tree.Index{def},
					colMap,
					indexes,
					oriPriKeyName,
					nil,
					ctx,
				); err != nil {
					return nil, err
				}

				indexes = append(indexes, indexInfo.TableDef.Indexes...)
				alterTable.Actions[i] = &plan.AlterTable_Action{
					Action: &plan.AlterTable_Action_AddIndex{
						AddIndex: &plan.AlterTableAddIndex{
							DbName:                databaseName,
							TableName:             tableName,
							OriginTablePrimaryKey: oriPriKeyName,
							IndexInfo:             indexInfo,
							IndexTableExist:       true,
						},
					},
				}
			default:
				return nil, moerr.NewInternalErrorf(
					ctx.GetContext(),
					unsupportedErrFmt,
					formatTreeNode(def),
				)
			}

		case *tree.AlterOptionRenameIndex:
			rename, err := renameIndex(ctx.GetContext(), tableName, indexes, opt)
			if err != nil {
				return nil, err
			}
			if rename.OldName != rename.NewName {
				alterTable.Actions[i] = &plan.AlterTable_Action{
					Action: &plan.AlterTable_Action_RenameIndex{RenameIndex: rename},
				}
			}
		case *tree.AlterOptionAlterIndex:
			alterTableIndex := new(plan.AlterTableAlterIndex)
			constraintName, found := resolveIndexName(indexes, string(opt.Name))
			alterTableIndex.IndexName = constraintName
			alterTableIndex.Visible = opt.Visibility == tree.VISIBLE_TYPE_VISIBLE
			if !found {
				return nil, moerr.NewInternalErrorf(
					ctx.GetContext(),
					"Can't ALTER '%s'; check that column/key exists",
					constraintName,
				)
			}
			alterTable.Actions[i] = &plan.AlterTable_Action{
				Action: &plan.AlterTable_Action_AlterIndex{
					AlterIndex: alterTableIndex,
				},
			}

		case *tree.AlterOptionAlterReIndex:
			alterTableReIndex := new(plan.AlterTableAlterReIndex)
			constraintName, found := resolveIndexName(indexes, string(opt.Name))
			alterTableReIndex.IndexName = constraintName
			// ForceSync (sync vs async rebuild) is the only build-time flag the
			// plan node carries. The shared index_option_list grammar already
			// restricts the algo (REINDEX rules cover only ivfflat/hnsw/ivfpq/
			// cagra) and validates option values (> 0); the per-index option
			// merge + reject happens at compile in Compile.ValidateReindexParams,
			// reading the options straight off the parse tree.
			alterTableReIndex.ForceSync = opt.ForceSync
			alterTableReIndex.Merge = opt.Merge
			if !found {
				return nil, moerr.NewInternalErrorf(
					ctx.GetContext(),
					"Can't REINDEX '%s'; check that column/key exists",
					constraintName,
				)
			}
			alterTable.Actions[i] = &plan.AlterTable_Action{
				Action: &plan.AlterTable_Action_AlterReindex{
					AlterReindex: alterTableReIndex,
				},
			}

		case *tree.AlterOptionAlterAutoUpdate:
			alterTableAutoUpdate := new(plan.AlterTableAlterAutoUpdate)
			constraintName, found := resolveIndexName(indexes, string(opt.Name))
			alterTableAutoUpdate.IndexName = constraintName

			switch opt.KeyType {
			case tree.INDEX_TYPE_IVFFLAT:
				if opt.Day < 0 {
					return nil, moerr.NewInternalErrorf(
						ctx.GetContext(),
						"day should be >= 0.",
					)
				}
				if opt.Hour < 0 || opt.Hour > 23 {
					return nil, moerr.NewInternalErrorf(
						ctx.GetContext(),
						"hour should be between 0 and 23.",
					)
				}
				alterTableAutoUpdate.AutoUpdate = opt.AutoUpdate
				alterTableAutoUpdate.Day = opt.Day
				alterTableAutoUpdate.Hour = opt.Hour
			default:
				return nil, moerr.NewInternalErrorf(
					ctx.GetContext(),
					unsupportedErrFmt,
					opt.KeyType.ToString(),
				)
			}
			if !found {
				return nil, moerr.NewInternalErrorf(
					ctx.GetContext(),
					"Can't REINDEX '%s'; check that column/key exists",
					constraintName,
				)
			}
			alterTable.Actions[i] = &plan.AlterTable_Action{
				Action: &plan.AlterTable_Action_AlterAutoUpdate{
					AlterAutoUpdate: alterTableAutoUpdate,
				},
			}

		case *tree.TableOptionComment:
			if err := validateTableComment(ctx.GetContext(), alterTable.TableDef.Name, opt.Comment); err != nil {
				return nil, err
			}
			alterTable.Actions[i] = &plan.AlterTable_Action{
				Action: &plan.AlterTable_Action_AlterComment{
					AlterComment: &plan.AlterTableComment{
						NewComment: opt.Comment,
					},
				},
			}

		case *tree.AlterOptionTableName:
			oldName := tableDef.Name
			newName := string(opt.Name.ToTableName().ObjectName)
			if oldName == newName {
				continue
			}

			_, destination, err := ctx.Resolve(databaseName, newName, nil)
			if err != nil {
				return nil, err
			}
			if destination != nil && (!tableDef.IsTemporary || destination.IsTemporary) {
				return nil, moerr.NewTableAlreadyExists(ctx.GetContext(), newName)
			}

			alterTable.Actions[i] = &plan.AlterTable_Action{
				Action: &plan.AlterTable_Action_AlterName{
					AlterName: &plan.AlterTableName{
						OldName: oldName,
						NewName: newName,
					},
				},
			}

			if !tableDef.IsTemporary && !IsFkBannedDatabase(databaseName) {
				updateSqls = append(updateSqls, getSqlForRenameTable(databaseName, oldName, newName)...)
			}
		case *tree.AlterOptionAlterCheck:
			name, err := resolveCheckName(ctx.GetContext(), tableDef, opt)
			if err != nil {
				return nil, err
			}
			if finalAlterCheckEnforcement(stmt.Options, i, string(opt.Name)) {
				// An already-enforced CHECK is a metadata no-op. A genuine
				// NOT ENFORCED -> ENFORCED transition stays INPLACE and is
				// validated by the executor before its metadata is published.
				if tableDef.CheckEnforced(name) {
					continue
				}
				if alterTable.CopyTableDef == nil {
					alterTable.CopyTableDef = DeepCopyTableDef(tableDef, true)
				}
				alterTable.CopyTableDef.SetCheckEnforced(name, true)
				continue
			}
			alterTable.Actions[i] = &plan.AlterTable_Action{
				Action: &plan.AlterTable_Action_DisableCheck{DisableCheck: name},
			}
		case *tree.TableOptionAutoIncrement:
			if tableHasAutoIncrementColumn(tableDef) {
				if err := validateAlterAutoIncrementValue(ctx.GetContext(), tableDef, opt.Value); err != nil {
					return nil, err
				}
				alterTable.Actions[i] = alterAutoIncrementAction(opt.Value)
			}
		case *tree.AlterOptionAlgorithm:
			// algorithm hint already consumed by ResolveAlterTableAlgorithm
			alterTable.Actions[i] = nil
		case *tree.AlterOptionLock:
			// lock already validated by resolveAndValidateLock
			alterTable.Actions[i] = nil

		case *tree.TableOptionCharset:
			continue

		case *tree.AlterTableModifyColumnClause:
			// defensively check again
			ok, _ := isInplaceModifyColumn(ctx.GetContext(), opt, tableDef, stmt.Options[:i]...)
			if !ok {
				return nil, moerr.NewInvalidInputf(
					ctx.GetContext(),
					"failed inplace check: %s",
					formatTreeNode(opt),
				)
			}

			if alterTable.CopyTableDef == nil {
				alterTable.CopyTableDef = DeepCopyTableDef(tableDef, true)
			}

			// update new column info to copy_table_def
			original := FindColumn(tableDef.Cols, opt.NewColumn.Name.ColName())
			if err := ModifyColumn(ctx, alterTable, opt); err != nil {
				return nil, err
			}
			target := FindColumn(alterTable.CopyTableDef.Cols, original.Name)
			colMap[original.Name] = target
			if len(tableDef.RefChildTbls) != 0 || len(tableDef.Fkeys) != 0 {
				if !alterCopyTypeValueUnchanged(original, target, false) {
					err := checkAlterReferencedColumnChanges(ctx, tableDef, map[uint64]alterReferencedColumn{
						original.ColId: {source: original, target: target},
					})
					if err != nil {
						return nil, err
					}
				}
			}
			name := columnCollationAttribute(opt.NewColumn.Attributes)
			if name != "" || columnCollations[original.Name] != "" {
				refreshCreateSQL = true
				if columnCollations == nil {
					columnCollations = make(map[string]string)
				}
				columnCollations[original.Name] = name
			}
		case *tree.AlterTableRenameColumnClause:
			if err := checkTableType(ctx.GetContext(), tableDef, ""); err != nil {
				return nil, err
			}

			col := FindColumn(
				alterTable.CopyTableDef.Cols,
				opt.OldColumnName.ColName(),
			)
			if col == nil || col.Hidden {
				return nil, moerr.NewBadFieldError(
					ctx.GetContext(),
					opt.OldColumnName.ColNameOrigin(),
					alterTable.TableDef.Name,
				)
			}
			oldColNameOrigin := col.OriginName
			newColNameOrigin := opt.NewColumnName.ColNameOrigin()

			if oldColNameOrigin == newColNameOrigin {
				continue
			}

			if err := checkColumnWithCheckDependency(ctx.GetContext(), tableDef, col); err != nil {
				return nil, err
			}

			sqls, err := updateRenameColumnInTableDef(
				ctx,
				col,
				alterTable.CopyTableDef,
				opt,
			)
			if err != nil {
				return nil, err
			}

			refreshCreateSQL = true
			oldName, newName := opt.OldColumnName.ColName(), opt.NewColumnName.ColName()
			if name := columnCollations[oldName]; name != "" {
				delete(columnCollations, oldName)
				columnCollations[newName] = name
			}

			if !tableDef.IsTemporary && !IsFkBannedDatabase(databaseName) {
				updateSqls = append(updateSqls,
					getSqlForRenameColumn(tableDef.DbName,
						alterTable.TableDef.Name,
						oldColNameOrigin,
						newColNameOrigin)...)
			}

			updateSqls = append(updateSqls, sqls...)

			alterTable.Actions = append(
				alterTable.Actions,
				&plan.AlterTable_Action{
					Action: &plan.AlterTable_Action_AlterRenameColumn{
						AlterRenameColumn: &plan.AlterRenameColumn{
							OldName:     oldColNameOrigin,
							NewName:     newColNameOrigin,
							SequenceNum: int32(col.Seqnum),
						},
					},
				},
			)

		default:
			return nil, moerr.NewInvalidInputf(
				ctx.GetContext(),
				unsupportedErrFmt,
				formatTreeNode(opt),
			)
		}
	}

	if alterTable.CopyTableDef != nil {
		// Disable actions also belong to the final replacement definition,
		// including those preceding the clause that created it.
		for _, action := range alterTable.Actions {
			if name := action.GetDisableCheck(); name != "" {
				alterTable.CopyTableDef.SetCheckEnforced(name, false)
			}
		}
		if refreshCreateSQL {
			if err := refreshInplaceCreateSQL(ctx, ref, alterTable, columnCollations, tableDefault); err != nil {
				return nil, err
			}
		}
		alterTable.Actions = append(alterTable.Actions, &plan.AlterTable_Action{
			Action: &plan.AlterTable_Action_AlterReplaceDef{
				AlterReplaceDef: &plan.AlterReplaceDef{},
			},
		})
	}

	if stmt.PartitionOption != nil {
		alterTable.AlterPartition = &plan.AlterPartitionOption{}

		switch p := stmt.PartitionOption.(type) {
		case *tree.AlterPartitionCountClause:
			sql, err := buildPartitionResizeSQL(ctx, tableDef, stmt.Table, p)
			if err != nil {
				return nil, err
			}
			// Both directions change routing. Rebuild and copy the existing rows.
			alterTable.AlterPartition.AlterType = plan.AlterPartitionType_RedefinePartitionTables
			alterTable.RawSQL = sql
		case *tree.AlterPartitionAddPartitionClause, *tree.AlterPartitionDropPartitionClause:
			if err := planManualPartitionChange(ctx, tableDef, stmt.PartitionOption, alterTable.AlterPartition); err != nil {
				return nil, err
			}
		case *tree.AlterPartitionTruncatePartitionClause:
			if !features.IsPartitioned(tableDef.FeatureFlag) {
				return nil, moerr.NewErrPartitionMgmtOnNonpartitioned(ctx.GetContext())
			}
			alterTable.AlterPartition.AlterType = plan.AlterPartitionType_TruncatePartitionTables
		case *tree.AlterPartitionRedefinePartitionClause:
			alterTable.AlterPartition.AlterType = plan.AlterPartitionType_RedefinePartitionTables
		default:
			return nil, moerr.NewNotSupportedf(
				ctx.GetContext(),
				unsupportedErrFmt,
				formatTreeNode(stmt.PartitionOption),
			)
		}
	}

	// Hints have no executable action. A nil element in the repeated
	// protobuf field would make a plan with ALGORITHM=INPLACE unmarshalable.
	alterTable.Actions = slices.DeleteFunc(alterTable.Actions, func(action *plan.AlterTable_Action) bool {
		return action == nil
	})
	alterTable.DetectSqls = detectSqls
	alterTable.UpdateFkSqls = updateSqls
	return &Plan{
		Plan: &plan.Plan_Ddl{
			Ddl: &plan.DataDefinition{
				DdlType: plan.DataDefinition_ALTER_TABLE,
				Definition: &plan.DataDefinition_AlterTable{
					AlterTable: alterTable,
				},
			},
		},
	}, nil
}

func buildLockTables(stmt *tree.LockTableStmt, ctx CompilerContext) (*Plan, error) {
	lockTables := make([]*plan.TableLockInfo, 0, len(stmt.TableLocks))
	uniqueTableName := make(map[string]bool)

	// Check table locks
	for _, tableLock := range stmt.TableLocks {
		tb := tableLock.Table

		// get table name
		tblName := string(tb.ObjectName)

		// get database name
		var schemaName string
		if len(tb.SchemaName) == 0 {
			schemaName = ctx.DefaultDatabase()
		} else {
			schemaName = string(tb.SchemaName)
		}

		// check table whether exist
		obj, tableDef, err := ctx.Resolve(schemaName, tblName, nil)
		if err != nil {
			return nil, err
		}
		if tableDef == nil {
			return nil, moerr.NewNoSuchTable(ctx.GetContext(), schemaName, tblName)
		}

		if obj.PubInfo != nil {
			return nil, moerr.NewInternalError(ctx.GetContext(), "cannot lock table in subscription database")
		}

		// check the stmt whether locks the same table
		if _, ok := uniqueTableName[tblName]; ok {
			return nil, moerr.NewInvalidInputf(ctx.GetContext(), "Not unique table %s", tblName)
		}

		uniqueTableName[tblName] = true

		tableLockInfo := &plan.TableLockInfo{
			LockType: plan.TableLockType(tableLock.LockType),
			TableDef: tableDef,
		}
		lockTables = append(lockTables, tableLockInfo)
	}

	LockTables := &plan.LockTables{
		TableLocks: lockTables,
	}

	return &Plan{
		Plan: &plan.Plan_Ddl{
			Ddl: &plan.DataDefinition{
				DdlType: plan.DataDefinition_LOCK_TABLES,
				Definition: &plan.DataDefinition_LockTables{
					LockTables: LockTables,
				},
			},
		},
	}, nil
}

func buildUnLockTables(stmt *tree.UnLockTableStmt, ctx CompilerContext) (*Plan, error) {
	unLockTables := &plan.UnLockTables{}
	return &Plan{
		Plan: &plan.Plan_Ddl{
			Ddl: &plan.DataDefinition{
				DdlType: plan.DataDefinition_UNLOCK_TABLES,
				Definition: &plan.DataDefinition_UnlockTables{
					UnlockTables: unLockTables,
				},
			},
		},
	}, nil
}

type FkData struct {
	// Only the catalog distinguishes omitted actions from explicit RESTRICT.
	// Keep the engine definition and SHOW CREATE serialization stable.
	omitDeleteRule, omitUpdateRule bool
	// fk reference to itself
	IsSelfRefer bool
	// the database that the fk refers to
	ParentDbName string
	// the table that the fk refers to
	ParentTableName string
	// the columns in foreign key
	Cols *plan.FkColName
	// the columns referred
	ColsReferred *plan.FkColName
	// fk definition
	Def *plan.ForeignKeyDef
	// the column typs in foreign key
	ColTyps map[int]*plan.Type
	// update foreign keys relations
	UpdateSql string
	// forward reference
	ForwardRefer bool
}

func isPartitionedTableDef(def *TableDef) bool {
	return def != nil && (def.Partition != nil || features.IsPartitioned(def.FeatureFlag))
}

// getForeignKeyData prepares the foreign key data.
// for fk refer except the self refer, it is same as the previous one.
// but for fk self refer, it is different in not checking fk self refer instantly.
// because it is not ready. It should be checked after the pk,uk has been ready.
func getForeignKeyData(ctx CompilerContext, dbName string, tableDef *TableDef, def *tree.ForeignKey) (*FkData, error) {
	if isPartitionedTableDef(tableDef) {
		return nil, moerr.NewErrForeignKeyOnPartitioned(ctx.GetContext())
	}
	refer := def.Refer
	fkData := FkData{
		omitDeleteRule: refer.OnDelete == tree.REFERENCE_OPTION_INVALID,
		omitUpdateRule: refer.OnUpdate == tree.REFERENCE_OPTION_INVALID,
		Def: &plan.ForeignKeyDef{
			Name:        def.ConstraintSymbol,
			Cols:        make([]uint64, len(def.KeyParts)),
			OnDelete:    getRefAction(refer.OnDelete),
			OnUpdate:    getRefAction(refer.OnUpdate),
			ForeignCols: make([]uint64, len(refer.KeyParts)),
		},
	}

	// get fk columns of create table
	fkData.Cols = &plan.FkColName{
		Cols: make([]string, len(def.KeyParts)),
	}
	fkData.ColTyps = make(map[int]*plan.Type)
	name2ColDef := make(map[string]*ColDef)
	for _, colDef := range tableDef.Cols {
		name2ColDef[colDef.Name] = colDef
	}
	// get the column (id,name,type) from tableDef for the foreign key
	for i, keyPart := range def.KeyParts {
		colName := keyPart.ColName.ColName()
		if colDef, has := name2ColDef[colName]; has {
			// column id from tableDef
			fkData.Def.Cols[i] = colDef.ColId
			// column name from tableDef
			fkData.Cols.Cols[i] = colDef.Name
			// column type from tableDef
			fkData.ColTyps[i] = &colDef.Typ
		} else {
			return nil, moerr.NewInternalErrorf(ctx.GetContext(), "column '%v' no exists in the creating table '%v'", keyPart.ColName.ColNameOrigin(), tableDef.Name)
		}
	}

	fkData.ColsReferred = &plan.FkColName{
		Cols: make([]string, len(refer.KeyParts)),
	}
	for i, part := range refer.KeyParts {
		fkData.ColsReferred.Cols[i] = part.ColName.ColName()
	}

	// get foreign table & their columns
	parentTableName := string(refer.TableName.ObjectName)
	parentDbName := string(refer.TableName.SchemaName)
	if parentDbName == "" {
		parentDbName = ctx.DefaultDatabase()
	}

	if IsFkBannedDatabase(parentDbName) {
		return nil, moerr.NewInternalErrorf(ctx.GetContext(), "can not refer foreign keys in %s", parentDbName)
	}

	// foreign key reference to itself
	if IsFkSelfRefer(parentDbName, parentTableName, dbName, tableDef.Name) {
		// should be handled later for fk self reference
		// PK and unique key may not be processed now
		// check fk columns can not reference to themselves
		// In self refer, the parent table is the table itself
		parentColumnsMap := make(map[string]int8)
		for _, part := range refer.KeyParts {
			parentColumnsMap[part.ColName.ColName()] = 0
		}
		for _, name := range fkData.Cols.Cols {
			if _, ok := parentColumnsMap[name]; ok {
				return nil, moerr.NewInternalErrorf(ctx.GetContext(), "foreign key %s can not reference to itself", name)
			}
		}
		// for fk self refer. column id may be not ready.
		fkData.IsSelfRefer = true
		fkData.ParentDbName = parentDbName
		fkData.ParentTableName = parentTableName
		fkData.Def.ForeignTbl = 0
		fkData.UpdateSql = getSqlForAddFk(dbName, tableDef.Name, &fkData)
		return &fkData, nil
	}

	fkData.ParentDbName = parentDbName
	fkData.ParentTableName = parentTableName

	// make insert mo_foreign_keys
	fkData.UpdateSql = getSqlForAddFk(dbName, tableDef.Name, &fkData)

	_, parentTableDef, err := ctx.Resolve(parentDbName, parentTableName, nil)
	if err != nil {
		return nil, err
	}
	if parentTableDef == nil {
		enabled, err := IsForeignKeyChecksEnabled(ctx)
		if err != nil {
			return nil, err
		}
		if !enabled {
			// A cyclic historical clone disables session checks to admit
			// forward references within the destination database.
			fkCtx := ctx.GetContext()
			if parentDbName != dbName &&
				fkCtx.Value(tree.CloneHistoricalCtxKey{}) == true &&
				fkCtx.Value(tree.CloneOuterForeignKeyChecksCtxKey{}) == true &&
				fkCtx.Value(defines.IgnoreForeignKey{}) != true &&
				fkCtx.Value(defines.DisableFkCheck{}) != true {
				return nil, moerr.NewNoSuchTable(fkCtx, parentDbName, parentTableName)
			}
			fkData.ForwardRefer = true
			return &fkData, nil
		}
		return nil, moerr.NewNoSuchTable(ctx.GetContext(), ctx.DefaultDatabase(), parentTableName)
	}

	if parentTableDef.IsTemporary {
		return nil, moerr.NewNotSupported(ctx.GetContext(), "add foreign key for temporary table")
	}
	if isPartitionedTableDef(parentTableDef) {
		return nil, moerr.NewErrForeignKeyOnPartitioned(ctx.GetContext())
	}

	fkData.Def.ForeignTbl = parentTableDef.TblId

	// separate the rest of the logic in previous version
	// into an independent function checkFkColsAreValid
	// for reusing it in fk self refer that checks the
	// columns in fk definition are valid or not.
	if err := checkFkColsAreValid(ctx, &fkData, parentTableDef); err != nil {
		return nil, err
	}

	return &fkData, nil
}

/*
checkFkColsAreValid check foreign key columns is valid or not, then it saves them.
the columns referred by the foreign key in the children table must appear in the unique keys or primary key
in the parent table.

For instance:
create table f1 (a int ,b int, c int ,d int ,e int,

	primary key(a,b),  unique key(c,d), unique key (e))

Case 1:

	single column like "a" ,"b", "c", "d", "e" can be used as the column in foreign key of the child table
	due to they are the member of the primary key or some Unique key.

Case 2:

	"a, b" can be used as the columns in the foreign key of the child table
	due to they are the member of the primary key.

	"c, d" can be used as the columns in the foreign key of the child table
	due to they are the member of some unique key.

Case 3:

	"a, c" can not be used due to they belong to the different primary key / unique key
*/
func checkFkColsAreValid(ctx CompilerContext, fkData *FkData, parentTableDef *TableDef) error {
	// colId in parent table-> position in parent table
	columnIdPos := make(map[uint64]int)
	// columnName in parent table -> position in parent table
	columnNamePos := make(map[string]int)
	// columnName of index and pk of parent table -> colId in parent table
	uniqueColumns := make([]map[string]uint64, 0, len(parentTableDef.Cols))

	// 1. collect parent column info
	for i, col := range parentTableDef.Cols {
		columnIdPos[col.ColId] = i
		columnNamePos[col.Name] = i
	}

	// 2. check if the referred column does not exist in the parent table
	for _, colName := range fkData.ColsReferred.Cols {
		if _, exists := columnNamePos[colName]; !exists { // column exists in parent table
			return moerr.NewInternalErrorf(ctx.GetContext(), "column '%v' no exists in table '%v'", colName, fkData.ParentTableName)
		}
	}
	if err := checkFkVirtualGeneratedColumns(ctx.GetContext(), parentTableDef, fkData.ColsReferred.Cols); err != nil {
		return err
	}

	// columnName in uk or pk -> its colId in the parent table
	collectIndexColumn := func(names []string) {
		ret := make(map[string]uint64)
		// columnName -> its colId in the parent table
		for _, colName := range names {
			ret[colName] = parentTableDef.Cols[columnNamePos[colName]].ColId
		}
		uniqueColumns = append(uniqueColumns, ret)
	}

	// 3. collect pk column info of the parent table
	if parentTableDef.Pkey != nil {
		collectIndexColumn(parentTableDef.Pkey.Names)
	}

	// 4. collect index column info of the parent table
	// secondary key?
	// now tableRef.Indices are empty, you can not test it
	for _, index := range parentTableDef.Indexes {
		if index.Unique {
			collectIndexColumn(index.Parts)
		}
	}

	// 5. check if there is at least one unique key or primary key should have
	// the columns referenced by the foreign keys in the children tables.
	matchCol := make([]uint64, 0, len(fkData.ColsReferred.Cols))
	// iterate on every pk or uk
	for _, uniqueColumn := range uniqueColumns {
		// iterate on the referred column of fk
		for i, colName := range fkData.ColsReferred.Cols {
			// check if the referred column exists in this pk or uk
			if colId, ok := uniqueColumn[colName]; ok {
				// check column type
				// left part of expr: column type in parent table
				// right part of expr: column type in child table
				if parentTableDef.Cols[columnIdPos[colId]].Typ.Id != fkData.ColTyps[i].Id {
					return moerr.NewInternalErrorf(ctx.GetContext(), "type of reference column '%v' is not match for column '%v'", colName, fkData.Cols.Cols[i])
				}
				matchCol = append(matchCol, colId)
			} else {
				// column in fk does not exist in this pk or uk
				matchCol = matchCol[:0]
				break
			}
		}

		if len(matchCol) > 0 {
			break
		}
	}

	if len(matchCol) == 0 {
		return moerr.NewInternalError(ctx.GetContext(), "failed to add the foreign key constraint")
	} else {
		fkData.Def.ForeignCols = matchCol
	}
	return nil
}

func checkFkVirtualGeneratedColumns(ctx context.Context, parentTableDef *TableDef, referredCols []string) error {
	for _, colName := range referredCols {
		colDef := FindColumn(parentTableDef.Cols, colName)
		if colDef == nil || colDef.GeneratedCol == nil || colDef.GeneratedCol.IsStored {
			continue
		}
		return moerr.NewInvalidInputf(ctx,
			"foreign key cannot reference virtual generated column '%s'",
			colDef.GetOriginCaseName())
	}
	return nil
}

// buildFkDataOfForwardRefer rebuilds the fk relationships based on
// the mo_catalog.mo_foreign_keys.
func buildFkDataOfForwardRefer(ctx CompilerContext,
	constraintName string,
	fkDefs []*FkReferDef,
	createTable *plan.CreateTable) (*FkData, error) {
	fkData := FkData{
		Def: &plan.ForeignKeyDef{
			Name:        constraintName,
			Cols:        make([]uint64, len(fkDefs)),
			OnDelete:    convertIntoReferAction(fkDefs[0].OnDelete),
			OnUpdate:    convertIntoReferAction(fkDefs[0].OnUpdate),
			ForeignCols: make([]uint64, len(fkDefs)),
		},
	}
	// 1. get tableDef of the child table
	_, childTableDef, err := ctx.Resolve(fkDefs[0].Db, fkDefs[0].Tbl, nil)
	if err != nil {
		return nil, err
	}
	if childTableDef == nil {
		return nil, moerr.NewNoSuchTable(ctx.GetContext(), fkDefs[0].Db, fkDefs[0].Tbl)
	}
	// 2. fill fkdata
	fkData.Cols = &plan.FkColName{
		Cols: make([]string, len(fkDefs)),
	}
	fkData.ColTyps = make(map[int]*plan.Type)

	name2ColDef := make(map[string]*ColDef)
	for _, def := range childTableDef.Cols {
		name2ColDef[def.Name] = def
	}
	for i, fkDef := range fkDefs {
		if colDef, has := name2ColDef[fkDef.Col]; has {
			// column id from tableDef
			fkData.Def.Cols[i] = colDef.ColId
			// column name from tableDef
			fkData.Cols.Cols[i] = colDef.Name
			// column type from tableDef
			fkData.ColTyps[i] = &colDef.Typ
		} else {
			return nil, moerr.NewInternalErrorf(ctx.GetContext(), "column '%v' no exists in table '%v'", fkDef.Col, fkDefs[0].Tbl)
		}
	}

	fkData.ColsReferred = &plan.FkColName{
		Cols: make([]string, len(fkDefs)),
	}
	for i, def := range fkDefs {
		fkData.ColsReferred.Cols[i] = def.ReferCol
	}

	// 3. check fk valid or not
	if err := checkFkColsAreValid(ctx, &fkData, createTable.TableDef); err != nil {
		return nil, err
	}
	return &fkData, nil
}

func getAutoIncrementOffsetFromVariables(ctx CompilerContext) (uint64, bool) {
	v, err := ctx.ResolveVariable("auto_increment_offset", true, false)
	if err == nil {
		if offset, ok := v.(int64); ok && offset > 1 {
			return uint64(offset - 1), true
		}
	}
	return 0, false
}

var unitDurations = map[string]time.Duration{
	"second": time.Second,
	"minute": time.Minute,
	"hour":   time.Hour,
	"day":    time.Hour * 24,
	"week":   time.Hour * 24 * 7,
	"month":  time.Hour * 24 * 30,
}

func parseDuration(ctx context.Context, period uint64, unit string) (time.Duration, error) {
	unitDuration, ok := unitDurations[strings.ToLower(unit)]
	if !ok {
		return 0, moerr.NewInvalidArg(ctx, "time unit", unit)
	}
	seconds := period * uint64(unitDuration)
	return time.Duration(seconds), nil
}

func buildCreatePitr(stmt *tree.CreatePitr, ctx CompilerContext) (*Plan, error) {
	// only sys can create cluster level pitr
	currentAccount := ctx.GetAccountName()
	currentAccountId, err := ctx.GetAccountId()
	if err != nil {
		return nil, err
	}
	if stmt.Level == tree.PITRLEVELCLUSTER && currentAccount != "sys" {
		return nil, moerr.NewInternalError(ctx.GetContext(), "only sys tenant can create cluster level pitr")
	}

	// only sys can create tenant level pitr for other tenant
	if stmt.Level == tree.PITRLEVELACCOUNT {
		if len(stmt.AccountName) > 0 && currentAccount != "sys" {
			return nil, moerr.NewInternalError(ctx.GetContext(), "only sys tenant can create tenant level pitr for other tenant")
		}
	}

	// Check PITR value range
	pitrVal := stmt.PitrValue
	if pitrVal <= 0 || pitrVal > 100 {
		return nil, moerr.NewInternalErrorf(ctx.GetContext(), "invalid pitr value %d", pitrVal)
	}

	// Check if PITR unit is valid
	pitrUnit := strings.ToLower(stmt.PitrUnit)
	if pitrUnit != "h" && pitrUnit != "d" && pitrUnit != "mo" && pitrUnit != "y" {
		return nil, moerr.NewInternalErrorf(ctx.GetContext(), "invalid pitr unit %s", pitrUnit)
	}

	// check pitr exists or not
	if string(stmt.Name) == SYSMOCATALOGPITR {
		return nil, moerr.NewInternalError(ctx.GetContext(), "pitr name is reserved")
	}

	// Validate related objects according to PITR level
	var databaseId uint64
	var tableId uint64
	accountId := currentAccountId
	accountName := currentAccount
	switch stmt.Level {
	case tree.PITRLEVELACCOUNT:
		if len(stmt.AccountName) > 0 {
			accountIds, err := ctx.ResolveAccountIds([]string{string(stmt.AccountName)})
			if err != nil {
				return nil, err
			}
			if len(accountIds) == 0 {
				return nil, moerr.NewInternalError(ctx.GetContext(), "account "+string(stmt.AccountName)+" does not exist")
			}
			accountId = accountIds[len(accountIds)-1]
			accountName = string(stmt.AccountName)
		}
	case tree.PITRLEVELDATABASE:
		if !ctx.DatabaseExists(string(stmt.DatabaseName), nil) {
			return nil, moerr.NewInternalError(ctx.GetContext(), "database "+string(stmt.DatabaseName)+" does not exist")
		}
		databaseId, err = ctx.GetDatabaseId(string(stmt.DatabaseName), nil)
		if err != nil {
			return nil, err
		}
	case tree.PITRLEVELTABLE:
		if !ctx.DatabaseExists(string(stmt.DatabaseName), nil) {
			return nil, moerr.NewInternalError(ctx.GetContext(), "database "+string(stmt.DatabaseName)+" does not exist")
		}
		objRef, tableDef, err := ctx.Resolve(string(stmt.DatabaseName), string(stmt.TableName), nil)
		if err != nil {
			return nil, err
		}
		if objRef == nil || tableDef == nil {
			return nil, moerr.NewInternalError(ctx.GetContext(), "table "+string(stmt.DatabaseName)+"."+string(stmt.TableName)+" does not exist")
		}
		tableId = tableDef.TblId
	}

	return &Plan{
		Plan: &plan.Plan_Ddl{
			Ddl: &plan.DataDefinition{
				DdlType: plan.DataDefinition_CREATE_PITR,
				Definition: &plan.DataDefinition_CreatePitr{
					CreatePitr: &plan.CreatePitr{
						IfNotExists:       stmt.IfNotExists,
						Name:              string(stmt.Name),
						Level:             int32(stmt.Level),
						AccountName:       accountName,
						DatabaseName:      string(stmt.DatabaseName),
						TableName:         string(stmt.TableName),
						PitrValue:         stmt.PitrValue,
						PitrUnit:          stmt.PitrUnit,
						DatabaseId:        databaseId,
						TableId:           tableId,
						AccountId:         accountId,
						CurrentAccountId:  currentAccountId,
						CurrentAccount:    currentAccount,
						OriginAccountName: len(stmt.AccountName) > 0,
					},
				},
			},
		},
	}, nil
}

func buildDropPitr(stmt *tree.DropPitr, ctx CompilerContext) (*Plan, error) {
	ddlType := plan.DataDefinition_DROP_PITR
	// Remove privilege check, no account ID validation

	// Build drop pitr plan
	dropPitr := &plan.DropPitr{
		IfExists: stmt.IfExists,
		Name:     string(stmt.Name),
	}

	return &Plan{
		Plan: &plan.Plan_Ddl{
			Ddl: &plan.DataDefinition{
				DdlType: ddlType,
				Definition: &plan.DataDefinition_DropPitr{
					DropPitr: dropPitr,
				},
			},
		},
	}, nil
}

func buildCreateCDC(stmt *tree.CreateCDC, ctx CompilerContext) (*Plan, error) {
	accountId, err := ctx.GetAccountId()
	if err != nil {
		return nil, err
	}
	return &Plan{
		Plan: &plan.Plan_Ddl{
			Ddl: &plan.DataDefinition{
				DdlType: plan.DataDefinition_CREATE_CDC,
				Definition: &plan.DataDefinition_CreateCdc{
					CreateCdc: &plan.CreateCDC{
						IfNotExists: stmt.IfNotExists,
						TaskName:    string(stmt.TaskName),
						SourceUri:   stmt.SourceUri,
						SinkType:    stmt.SinkType,
						SinkUri:     stmt.SinkUri,
						Tables:      stmt.Tables,
						Option:      stmt.Option,
						UserName:    ctx.GetUserName(),
						AccountName: ctx.GetAccountName(),
						AccountId:   accountId,
					},
				},
			},
		},
	}, nil
}

func buildDropCDC(stmt *tree.DropCDC, ctx CompilerContext) (*Plan, error) {
	accountId, err := ctx.GetAccountId()
	if err != nil {
		return nil, err
	}
	return &Plan{
		Plan: &plan.Plan_Ddl{
			Ddl: &plan.DataDefinition{
				DdlType: plan.DataDefinition_DROP_CDC,
				Definition: &plan.DataDefinition_DropCdc{
					DropCdc: &plan.DropCDC{
						IfExists:  stmt.IfExists,
						AccountId: accountId,
						All:       stmt.Option.All,
						TaskName:  string(stmt.Option.TaskName),
					},
				},
			},
		},
	}, nil
}

func buildPartitionResizeSQL(
	ctx CompilerContext, tableDef *plan.TableDef, table *tree.TableName, change *tree.AlterPartitionCountClause,
) (string, error) {
	reqCtx := ctx.GetContext()
	create, err := parsers.ParsePartitionCreate(reqCtx, tableDef, ctx.GetLowerCaseTableNames(), "PIPES_AS_CONCAT")
	if err != nil {
		return "", err
	}
	defer create.Free()
	if create.PartitionOption == nil || create.PartitionOption.PartBy == nil {
		return "", moerr.NewErrPartitionMgmtOnNonpartitioned(reqCtx)
	}

	option := create.PartitionOption
	coalesce := change.Typ == tree.AlterPartitionCoalescePartition
	switch option.PartBy.PType.(type) {
	case *tree.HashType, *tree.KeyType:
		// HASH and KEY share the count-based partition layout.
	default:
		if coalesce {
			return "", moerr.NewErrCoalesceOnlyOnHashPartition(reqCtx)
		}
		if _, ok := option.PartBy.PType.(*tree.RangeType); ok {
			return "", moerr.NewPartitionsMustBeDefined(reqCtx, "RANGE")
		}
		return "", moerr.NewPartitionsMustBeDefined(reqCtx, "LIST")
	}

	current := max(option.PartBy.Num, uint64(len(option.Partitions)), 1)
	if coalesce {
		if change.Count == 0 {
			return "", moerr.NewErrCoalescePartitionNoPartition(reqCtx)
		}
		if change.Count >= current {
			return "", moerr.NewErrDropLastPartition(reqCtx)
		}
		option.PartBy.Num = current - change.Count
		// Free the removed definitions along with the rest of the parsed CREATE.
		if option.PartBy.Num < uint64(len(option.Partitions)) {
			parts := option.Partitions
			defer func() { option.Partitions = parts }()
			option.Partitions = parts[:option.PartBy.Num]
		}
	} else {
		if change.Count == 0 {
			return "", moerr.NewErrAddPartitionNoNewPartition(reqCtx)
		}
		const maxPartitions = 8192
		if current > maxPartitions || change.Count > maxPartitions-current {
			return "", moerr.NewErrTooManyPartitions(reqCtx)
		}
		option.PartBy.Num = current + change.Count
		if len(option.Partitions) > 0 {
			names := make(map[string]struct{}, len(option.Partitions))
			for _, part := range option.Partitions {
				names[sqlcompat.ToLower(string(part.Name))] = struct{}{}
			}
			for i := current; i < option.PartBy.Num; i++ {
				name := fmt.Sprintf("p%d", i)
				if _, exists := names[name]; exists {
					return "", moerr.NewSameNamePartition(reqCtx, name)
				}
				option.Partitions = append(option.Partitions, tree.NewPartition(tree.Identifier(name), nil, nil, nil))
			}
		}
	}
	redefine := &tree.AlterTable{
		Table:           table,
		PartitionOption: &tree.AlterPartitionRedefinePartitionClause{PartitionOption: option},
	}
	return tree.StringWithOpts(redefine, dialect.MYSQL, tree.WithQuoteIdentifier(), tree.WithSingleQuoteString(), tree.WithReplayableComparisonOps()), nil
}

// validateWriteFilePattern validates the WRITE_FILE_PATTERN option that makes an
// external table writable, plus the column restrictions writability implies.
// No-op for read-only external tables (option absent). tableDef may be nil when
// only the param-level options need checking.
// effectiveWriteCompression applies GetCompressType, the detector the read
// path uses, over several paths: an explicit non-auto compression wins,
// otherwise the first path whose name implies compression decides. Returns the
// effective type and whether it is compressed. Sharing the detector keeps
// write validation from accepting a pattern the read path would decompress.
func effectiveWriteCompression(comp string, paths ...string) (string, bool) {
	comp = strings.TrimSpace(comp)
	if comp != "" && !strings.EqualFold(comp, tree.AUTO) {
		eff := GetCompressType(comp, "")
		return eff, eff != tree.NOCOMPRESS
	}
	for _, p := range paths {
		if eff := GetCompressType("", p); eff != tree.NOCOMPRESS {
			return eff, true
		}
	}
	return tree.NOCOMPRESS, false
}

func validateWriteFilePattern(ctx context.Context, param *tree.ExternParam, tableDef *TableDef) error {
	pattern, ok := GetWriteFilePattern(param)
	if !ok {
		return nil
	}
	if !strings.HasPrefix(pattern, "stage://") {
		return moerr.NewBadConfigf(ctx, "WRITE_FILE_PATTERN must be a stage:// path, got '%s'", pattern)
	}
	// Duplicate option keys would let validation inspect a different value than
	// the one the read-side init later keeps (it walks the whole slice, last
	// wins) — so a table could validate as csv and run as parquet.
	if err := rejectDuplicateKeys(ctx, param.Option,
		[]string{"format", "jsondata", "compression", "filepath", ExternalWriteFilePatternKey}); err != nil {
		return err
	}
	// The writer streams plain bytes; the read path decompresses based on the
	// COMPRESSION option (or, when unset/auto, the file suffix), so any
	// effective compression — from the option, the read FILEPATH glob, or the
	// write pattern itself — would make the produced files unreadable.
	comp := param.CompressType
	if comp == "" {
		comp = getRawOption(param.Option, "compression")
	}
	if eff, compressed := effectiveWriteCompression(comp, getRawOption(param.Option, "filepath"), pattern); compressed {
		return moerr.NewBadConfigf(ctx, "writable external table does not support compression (effective '%s'); the writer emits uncompressed files", eff)
	}
	format := strings.ToLower(param.Format)
	if format == "" {
		format = strings.ToLower(getRawOption(param.Option, "format"))
	}
	if format != tree.CSV && format != tree.JSONLINE {
		return moerr.NewBadConfigf(ctx, "writable external table only supports csv and jsonline formats, got '%s'", format)
	}
	if format == tree.JSONLINE {
		jsondata := strings.ToLower(param.JsonData)
		if jsondata == "" {
			jsondata = strings.ToLower(getRawOption(param.Option, "jsondata"))
		}
		// The writer emits one JSON object per line; jsondata='array' tables would
		// not be able to read back their own output.
		if jsondata == tree.ARRAY {
			return moerr.NewBadConfig(ctx, "writable external table does not support jsondata 'array', use 'object'")
		}
		// JSON strings have no enclosure mechanism: a printable line terminator
		// occurring inside a value would split the record on readback. \n and
		// \r\n are safe because the JSON encoder \u-escapes control characters.
		if param.Tail != nil && param.Tail.Lines != nil && param.Tail.Lines.TerminatedBy != nil {
			if v := param.Tail.Lines.TerminatedBy.Value; v != "" && v != "\n" && v != "\r\n" {
				return moerr.NewBadConfig(ctx, "writable external table with format 'jsonline' only supports LINES TERMINATED BY '\\n' or '\\r\\n'")
			}
		}
		// COMMENT is unsafe for jsonline: the reader matches the marker against the
		// raw line prefix before LINES STARTING BY is consumed, but every jsonline
		// record deterministically begins with LINES STARTING BY + '{' and JSON has
		// no enclosure mechanism to hide it. A marker such as '{' would skip every
		// row the writer produced, so reject COMMENT on writable jsonline tables.
		if GetCSVComment(param) != "" {
			return moerr.NewBadConfig(ctx, "writable external table with format 'jsonline' does not support the COMMENT option")
		}
	}
	if format == tree.CSV {
		if err := validateWritableComment(ctx, param); err != nil {
			return err
		}
	}
	// Dry-run the pattern against a fixed timestamp to reject bad directives at DDL time.
	if _, err := externalwrite.ExpandFilePattern(pattern, time.Unix(0, 0).UTC()); err != nil {
		return err
	}
	// Every parallel pipeline owns one writer and expands the pattern against the
	// same statement timestamp, so without a per-writer-unique directive all
	// pipelines would open the identical path and clobber each other.
	if !externalwrite.PatternHasUniqueDirective(pattern) {
		return moerr.NewBadConfigf(ctx, "WRITE_FILE_PATTERN must contain a %%U or %%<n>N directive so parallel writers produce distinct files, got '%s'", pattern)
	}
	// Reject FIELDS/LINES combinations the writer cannot make round-trip.
	if param.Tail != nil {
		if err := validateWritableEscape(ctx, param.Tail); err != nil {
			return err
		}
		// The reader skips IGNORE N LINES per file, but the writer emits no
		// header lines, so real data rows would be discarded on readback.
		if param.Tail.IgnoredLines > 0 {
			return moerr.NewBadConfig(ctx, "writable external table does not support IGNORE ... LINES")
		}
	}
	if tableDef != nil {
		for _, col := range tableDef.Cols {
			// Hidden/synthetic columns (e.g. the fake-PK column added to tables
			// without a primary key) are never written to the output file.
			if col.Hidden {
				continue
			}
			// AUTO_INCREMENT values are generated by the PreInsert operator, which
			// the minimal external-insert plan does not run.
			if col.Typ.AutoIncr {
				return moerr.NewBadConfigf(ctx, "writable external table does not support AUTO_INCREMENT column '%s'", col.Name)
			}
			// Generated columns are recomputed (and explicit writes rejected) only
			// by the normal insert/load binders. The external INSERT/LOAD path uses
			// the minimal legacy builder, which neither filters nor recomputes them,
			// so a generated column would store arbitrary or NULL/default values.
			if col.GeneratedCol != nil {
				return moerr.NewBadConfigf(ctx, "writable external table does not support generated column '%s'", col.Name)
			}
			// Binary payloads cannot round-trip through JSON strings: bit bytes
			// >= 0x80 are invalid UTF-8, and binary/varbinary/blob would need a
			// base64 encoding the jsonline READER does not decode.
			if format == tree.JSONLINE {
				switch types.T(col.Typ.Id) {
				case types.T_bit, types.T_binary, types.T_varbinary, types.T_blob:
					return moerr.NewBadConfigf(ctx, "writable external table with format 'jsonline' does not support %s column '%s'",
						strings.ToLower(types.T(col.Typ.Id).String()), col.Name)
				}
			}
		}
	}
	return nil
}

// validateWritableComment rejects CSV COMMENT markers the writer cannot make
// round-trip. The reader skips a line whose RAW prefix (before unquoting)
// matches the marker, so the writer must never produce such a line. The writer
// guards a non-NULL, unenclosed first field by enclosing it (the line then
// begins with the enclosure byte), but three structural cases cannot be guarded
// that way and are rejected here:
//
//  1. LINES STARTING BY: the marker is matched on the raw prefix BEFORE the
//     starting-by prefix is consumed, so a marker contained in that fixed prefix
//     (e.g. COMMENT 'REM' with LINES STARTING BY 'REM:') skips every row. COMMENT
//     and LINES STARTING BY are therefore mutually exclusive for writable tables.
//  2. The enclosure byte: a first field that must be enclosed (or the writer's
//     own guard) makes the line begin with the enclosure byte, so a marker that
//     begins with it would skip those rows. Enclosing cannot help — it is the
//     collision. Reject a marker whose first byte is the enclosure byte.
//  3. The escape byte: the writer escapes the (unenclosed) first field, so a
//     value can be written starting with the escape byte (e.g. a doubled escape),
//     which a marker beginning with that byte would skip. Reject it too.
//  4. The field terminator: an empty first field makes the line begin with the
//     terminator, so a marker beginning with it would skip such rows. Reject it.
//  5. The NULL sentinel: a NULL first column is written verbatim as `\N` (it
//     cannot be enclosed without reading back as the string), so a marker that is
//     a prefix of `\N` (or vice-versa) skips every row with a leading NULL. The
//     sentinel uses a literal backslash regardless of the configured escape, so
//     this is checked independently of rule 3.
func validateWritableComment(ctx context.Context, param *tree.ExternParam) error {
	comment := GetCSVComment(param)
	if comment == "" {
		return nil
	}
	var fields *tree.Fields
	if param.Tail != nil {
		if param.Tail.Lines != nil && param.Tail.Lines.StartingBy != "" {
			return moerr.NewBadConfig(ctx, "writable external table does not support COMMENT together with LINES STARTING BY")
		}
		fields = param.Tail.Fields
	}
	enclosed := byte('"')
	if fields != nil && fields.EnclosedBy != nil && fields.EnclosedBy.Value != 0 {
		enclosed = fields.EnclosedBy.Value
	}
	if comment[0] == enclosed {
		return moerr.NewBadConfigf(ctx, "writable external table COMMENT must not start with the enclosure byte '%c'", enclosed)
	}
	// Escape byte: default '\\'; an explicit empty FIELDS ESCAPED BY disables it.
	escape := byte('\\')
	if fields != nil && fields.EscapedBy != nil {
		escape = fields.EscapedBy.Value // 0 means escaping disabled
	}
	if escape != 0 && comment[0] == escape {
		return moerr.NewBadConfigf(ctx, "writable external table COMMENT must not start with the escape byte '%c'", escape)
	}
	// Field terminator: default ','; an empty first field starts the line with it.
	fieldTerm := ","
	if fields != nil && fields.Terminated != nil && fields.Terminated.Value != "" {
		fieldTerm = fields.Terminated.Value
	}
	if comment[0] == fieldTerm[0] {
		return moerr.NewBadConfigf(ctx, "writable external table COMMENT must not start with the field terminator byte '%c'", fieldTerm[0])
	}
	csvNull := `\N`
	if strings.HasPrefix(comment, csvNull) || strings.HasPrefix(csvNull, comment) {
		return moerr.NewBadConfig(ctx, "writable external table COMMENT must not collide with the NULL sentinel \\N")
	}
	return nil
}

// validateWritableEscape checks that the FIELDS/LINES configuration can
// round-trip through the writer + reader pair.
//
// Escape: the writer escapes by doubling the character, and the reader
// unescapes E-sequences in BOTH quoted and unquoted fields, so a custom escape
// must not collide with bytes the reader treats specially. An empty FIELDS
// ESCAPED BY
// (escaping disabled) is allowed; the writer disables escaping too. Note: with
// any non-'\\' escape (including disabled), a string whose content is exactly
// `\N` reads back as NULL — the reader matches the null sentinel after
// unescaping and only exempts it for the default backslash.
//
// Enclosure: values containing structural bytes are written enclosed
// (OPTIONALLY ENCLOSED semantics), which requires the enclosure byte itself
// to be distinguishable from the terminators — no quoting discipline can fix
// an enclosure byte that also begins a field or record boundary.
func validateWritableEscape(ctx context.Context, tail *tree.TailParameter) error {
	f := tail.Fields

	fieldTerm := ","
	enclosed := byte('"')
	var esc byte = '\\'
	if f != nil {
		if f.Terminated != nil && f.Terminated.Value != "" {
			fieldTerm = f.Terminated.Value
		}
		if f.EnclosedBy != nil && f.EnclosedBy.Value != 0 {
			enclosed = f.EnclosedBy.Value
		}
		if f.EscapedBy != nil {
			esc = f.EscapedBy.Value // 0 = escaping disabled
		}
	}
	lineTerm := "\n"
	startingBy := ""
	if l := tail.Lines; l != nil {
		if l.TerminatedBy != nil && l.TerminatedBy.Value != "" {
			lineTerm = l.TerminatedBy.Value
		}
		startingBy = l.StartingBy
	}

	// The CSV reader rejects a field terminator whose first byte is a quote,
	// CR, LF or NUL (csvparser.validDelim / NewCSVParser), so such a table
	// could be created and written but never read back.
	if b := fieldTerm[0]; b == 0 || b == '"' || b == '\r' || b == '\n' {
		return moerr.NewBadConfig(ctx, "writable external table FIELDS TERMINATED BY cannot start with a quote, CR, LF or NUL byte")
	}

	// The escape/enclosure conflict applies to the DEFAULT backslash escape
	// too: ENCLOSED BY '\\' with the default escape makes the tokenizer's
	// doubled-delimiter collapse and the unescaper both consume the same
	// bytes, corrupting values on readback.
	if esc != 0 && esc == enclosed {
		return moerr.NewBadConfigf(ctx, "writable external table cannot use FIELDS ESCAPED BY '%c': it conflicts with the enclosure character", esc)
	}
	if esc != 0 && esc != '\\' {
		// The reader's unescaper maps E+{0,b,n,r,t,Z} to control characters, so a
		// doubled escape (E E) would decode to a control char instead of E itself.
		if strings.IndexByte("0bnrtZ", esc) >= 0 {
			return moerr.NewBadConfigf(ctx, "writable external table cannot use FIELDS ESCAPED BY '%c': the reader maps '%c'-sequences to control characters", esc, esc)
		}
		// Control bytes as the escape would collide with the writer's own
		// E+'r' CR encoding and the reader's record handling.
		if esc < 0x20 || esc == 0x7f {
			return moerr.NewBadConfig(ctx, "writable external table cannot use a control character as FIELDS ESCAPED BY")
		}
		for _, s := range []string{fieldTerm, lineTerm, startingBy} {
			if strings.IndexByte(s, esc) >= 0 {
				return moerr.NewBadConfigf(ctx, "writable external table cannot use FIELDS ESCAPED BY '%c': it occurs in a field/line terminator or LINES STARTING BY", esc)
			}
		}
	}

	// The writer encloses values containing structural bytes; the enclosure
	// byte must not itself be part of a terminator or the record prefix.
	for _, s := range []string{fieldTerm, lineTerm, startingBy} {
		if strings.IndexByte(s, enclosed) >= 0 {
			return moerr.NewBadConfigf(ctx, "writable external table cannot use ENCLOSED BY '%c': it occurs in a field/line terminator or LINES STARTING BY", enclosed)
		}
	}
	return nil
}

// validateAndSetHivePartitionOptions parses and validates hive_partitioning options from the DDL,
// normalizes partition column names, extracts column types, and strips hive keys from Option[].
func validateAndSetHivePartitionOptions(ctx context.Context, proc *process.Process, stmt *tree.CreateTable, createTable *plan.CreateTable) error {
	raw := stmt.Param.Option

	if err := rejectDuplicateKeys(ctx, raw, []string{"hive_partitioning", "hive_partition_columns"}); err != nil {
		return err
	}

	hiveEnabled, hiveCols, err := parseHiveOptionsFromRawOptions(ctx, raw)
	if err != nil {
		return err
	}
	if !hiveEnabled {
		return nil
	}

	if err := rejectDuplicateKeys(ctx, raw, []string{"format", "filepath"}); err != nil {
		return err
	}

	rawFormat := strings.ToLower(getRawOption(raw, "format"))
	if rawFormat != "parquet" {
		return moerr.NewBadConfigf(ctx, "hive_partitioning currently only supports format='parquet', got '%s'", rawFormat)
	}

	rawFilepath := getRawOption(raw, "filepath")
	if len(stmt.Param.StageName) != 0 || strings.HasPrefix(rawFilepath, "stage://") {
		return moerr.NewBadConfig(ctx, "hive_partitioning does not support stage external tables")
	}

	if len(hiveCols) == 0 || (len(hiveCols) == 1 && strings.EqualFold(strings.TrimSpace(hiveCols[0]), "auto")) {
		prepareHiveInferenceParam(stmt.Param, raw)
		if err := AuthorizeExternalFileAccess(stmt.Param, proc); err != nil {
			return err
		}
		scoped := *stmt.Param
		scoped.Ctx = process.SQLFileAccessContext(ctx, proc)
		hiveCols, err = inferHivePartitionColumns(scoped.Ctx, &scoped)
		if err != nil {
			return err
		}
	}

	normalized := make([]string, 0, len(hiveCols))
	colTypes := make([]tree.HivePartColType, 0, len(hiveCols))
	seen := make(map[string]bool)
	for _, pc := range hiveCols {
		col := findColInTableDefCaseInsensitive(createTable.TableDef.Cols, pc)
		if col == nil {
			return moerr.NewBadConfigf(ctx, "partition column '%s' not found in table columns", pc)
		}
		if col.Hidden {
			return moerr.NewBadConfigf(ctx, "partition column '%s' cannot be a hidden column", pc)
		}
		if col.GeneratedCol != nil {
			return moerr.NewBadConfigf(ctx, "partition column '%s' cannot be a generated column", pc)
		}
		typId := types.T(col.Typ.Id)
		if typId.IsArrayRelate() {
			// IsArrayRelate covers all six vector types: a vector can never
			// round-trip through a `col=value` path component, so the rejection
			// applies to the narrow types exactly as it does to vecf32/vecf64.
			return moerr.NewBadConfigf(ctx, "partition column '%s' cannot be a VECTOR type", pc)
		}
		canonical := sqlcompat.ToLower(col.Name)
		if seen[canonical] {
			return moerr.NewBadConfigf(ctx, "duplicate partition column '%s'", pc)
		}
		seen[canonical] = true
		normalized = append(normalized, canonical)

		nullable := true
		if col.Default != nil {
			nullable = col.Default.NullAbility
		}
		colTypes = append(colTypes, tree.HivePartColType{
			Id:            col.Typ.Id,
			Width:         col.Typ.Width,
			Scale:         col.Typ.Scale,
			Enumvalues:    col.Typ.Enumvalues,
			EnumEncoding:  col.Typ.EnumEncoding,
			EnumCollation: col.Typ.EnumCollation,
			NullAbility:   nullable,
		})
	}

	stmt.Param.HivePartitioning = true
	stmt.Param.HivePartitionCols = normalized
	stmt.Param.HivePartitionColTypes = colTypes
	stmt.Param.Option = stripHiveOptionKeys(stmt.Param.Option)
	return nil
}

func prepareHiveInferenceParam(param *tree.ExternParam, options []string) {
	if param.Filepath == "" {
		param.Filepath = getRawOption(options, "filepath")
	}
	if param.Format == "" {
		param.Format = strings.ToLower(getRawOption(options, "format"))
	}
	if param.ScanType != tree.S3 {
		return
	}
	if param.S3Param == nil {
		param.S3Param = &tree.S3Parameter{}
	}
	if param.S3Param.Endpoint == "" {
		param.S3Param.Endpoint = getRawOption(options, "endpoint")
	}
	if param.S3Param.Region == "" {
		param.S3Param.Region = getRawOption(options, "region")
	}
	if param.S3Param.APIKey == "" {
		param.S3Param.APIKey = getRawOption(options, "access_key_id")
	}
	if param.S3Param.APISecret == "" {
		param.S3Param.APISecret = getRawOption(options, "secret_access_key")
	}
	if param.S3Param.Bucket == "" {
		param.S3Param.Bucket = getRawOption(options, "bucket")
	}
	if param.S3Param.Provider == "" {
		param.S3Param.Provider = getRawOption(options, "provider")
	}
	if param.S3Param.RoleArn == "" {
		param.S3Param.RoleArn = getRawOption(options, "role_arn")
	}
	if param.S3Param.ExternalId == "" {
		param.S3Param.ExternalId = getRawOption(options, "external_id")
	}
}

const (
	hivePartitionInferMaxDepth      = 16
	hivePartitionInferMaxListCalls  = 64
	hivePartitionInferMaxSampleDirs = 64
)

func inferHivePartitionColumns(ctx context.Context, param *tree.ExternParam) ([]string, error) {
	basePath := normalizeHiveInferPath(param.Filepath)
	listDir, err := newHiveInferListDir(param, basePath)
	if err != nil {
		return nil, err
	}

	currentPrefixes := []string{basePath}
	inferred := make([]string, 0)
	listCalls := 0
	for depth := 0; depth < hivePartitionInferMaxDepth && len(currentPrefixes) > 0; depth++ {
		var levelKey string
		nextPrefixes := make([]string, 0)
		for _, prefix := range currentPrefixes {
			listCalls++
			if listCalls > hivePartitionInferMaxListCalls {
				return nil, moerr.NewBadConfigf(ctx,
					"hive partition auto inference exceeded %d List calls; specify hive_partition_columns explicitly",
					hivePartitionInferMaxListCalls)
			}
			for entry, err := range listDir(ctx, prefix) {
				if err != nil {
					return nil, moerr.NewBadConfigf(ctx,
						"hive partition auto inference failed to list '%s': %v; specify hive_partition_columns explicitly",
						prefix, err)
				}
				if entry == nil || !entry.IsDir || isHiveInferHidden(entry.Name) {
					continue
				}
				key, isHive, err := parseHiveInferSegmentKey(entry.Name)
				if err != nil {
					return nil, err
				}
				if !isHive {
					continue
				}
				if levelKey == "" {
					levelKey = key
				} else if levelKey != key {
					return nil, moerr.NewBadConfigf(ctx,
						"hive partition auto inference found mixed keys '%s' and '%s' at the same level; specify hive_partition_columns explicitly",
						levelKey, key)
				}
				if len(nextPrefixes) < hivePartitionInferMaxSampleDirs {
					nextPrefixes = append(nextPrefixes, path.Join(prefix, entry.Name))
				}
			}
			if len(nextPrefixes) >= hivePartitionInferMaxSampleDirs {
				break
			}
		}
		if levelKey == "" {
			break
		}
		inferred = append(inferred, levelKey)
		currentPrefixes = nextPrefixes
	}
	if len(inferred) == 0 {
		return nil, moerr.NewBadConfig(ctx,
			"hive partition auto inference found no hive-style partition directories; specify hive_partition_columns explicitly")
	}
	return inferred, nil
}

type hiveInferListDirFunc func(ctx context.Context, prefix string) iter.Seq2[*fileservice.DirEntry, error]

func newHiveInferListDir(param *tree.ExternParam, basePath string) (hiveInferListDirFunc, error) {
	if param.ScanType == tree.S3 {
		fs, baseReadPath, err := GetForETLWithType(param, basePath)
		if err != nil {
			return nil, err
		}
		return func(ctx context.Context, prefix string) iter.Seq2[*fileservice.DirEntry, error] {
			return fs.List(ctx, deriveHiveInferReadPath(basePath, baseReadPath, prefix))
		}, nil
	}
	return func(ctx context.Context, prefix string) iter.Seq2[*fileservice.DirEntry, error] {
		fs, readPath, err := GetForETLWithType(param, prefix)
		if err != nil {
			return func(yield func(*fileservice.DirEntry, error) bool) {
				yield(nil, err)
			}
		}
		return fs.List(ctx, readPath)
	}, nil
}

func normalizeHiveInferPath(p string) string {
	p = strings.TrimSpace(p)
	if strings.HasPrefix(p, "etl:") {
		return path.Clean(p)
	}
	if strings.Contains(p, fileservice.ServiceNameSeparator) {
		return path.Clean(p)
	}
	return path.Clean("/" + p)
}

func deriveHiveInferReadPath(basePath, baseReadPath, prefix string) string {
	prefix = normalizeHiveInferPath(prefix)
	if prefix == basePath {
		return baseReadPath
	}
	if !strings.HasPrefix(prefix, basePath+"/") {
		return prefix
	}
	rel := strings.TrimPrefix(prefix, basePath+"/")
	if rel == "" {
		return baseReadPath
	}
	if baseReadPath == "" || baseReadPath == "." {
		return rel
	}
	return path.Join(baseReadPath, rel)
}

func parseHiveInferSegmentKey(segment string) (string, bool, error) {
	idx := strings.IndexByte(segment, '=')
	if idx <= 0 {
		return "", false, nil
	}
	key := segment[:idx]
	if key == "." || key == ".." {
		return "", true, moerr.NewBadConfigf(context.Background(),
			"invalid hive partition key '%s' during auto inference", key)
	}
	for _, r := range key {
		if r != '_' && (r < '0' || r > '9') && (r < 'a' || r > 'z') && (r < 'A' || r > 'Z') {
			return "", true, moerr.NewBadConfigf(context.Background(),
				"invalid hive partition key '%s' during auto inference", key)
		}
	}
	return strings.ToLower(key), true, nil
}

func isHiveInferHidden(name string) bool {
	return len(name) > 0 && (name[0] == '.' || name[0] == '_')
}

func parseHiveOptionsFromRawOptions(ctx context.Context, options []string) (enabled bool, cols []string, err error) {
	var hiveVal string
	var colsVal string
	for i := 0; i < len(options); i += 2 {
		key := strings.ToLower(options[i])
		switch key {
		case "hive_partitioning":
			hiveVal = strings.ToLower(options[i+1])
		case "hive_partition_columns":
			colsVal = options[i+1]
		}
	}
	if hiveVal == "" {
		if strings.TrimSpace(colsVal) != "" {
			return false, nil, moerr.NewBadConfig(ctx, "hive_partition_columns requires hive_partitioning='true'")
		}
		return false, nil, nil
	}
	if hiveVal != "true" && hiveVal != "false" {
		return false, nil, moerr.NewBadConfigf(ctx, "hive_partitioning must be 'true' or 'false', got '%s'", hiveVal)
	}
	if hiveVal == "false" {
		if strings.TrimSpace(colsVal) != "" {
			return false, nil, moerr.NewBadConfig(ctx, "hive_partition_columns requires hive_partitioning='true'")
		}
		return false, nil, nil
	}
	if colsVal == "" {
		return true, nil, nil
	}
	parts := strings.Split(colsVal, ",")
	cols = make([]string, 0, len(parts))
	for _, p := range parts {
		p = strings.TrimSpace(p)
		if p != "" {
			cols = append(cols, p)
		}
	}
	return true, cols, nil
}

func rejectDuplicateKeys(ctx context.Context, options []string, keys []string) error {
	keySet := make(map[string]bool, len(keys))
	for _, k := range keys {
		keySet[k] = true
	}
	seen := make(map[string]bool)
	for i := 0; i < len(options); i += 2 {
		key := strings.ToLower(options[i])
		if !keySet[key] {
			continue
		}
		if seen[key] {
			return moerr.NewBadConfigf(ctx, "duplicate option key '%s'", key)
		}
		seen[key] = true
	}
	return nil
}

func getRawOption(options []string, key string) string {
	for i := 0; i < len(options); i += 2 {
		if strings.ToLower(options[i]) == key {
			return options[i+1]
		}
	}
	return ""
}

func stripHiveOptionKeys(opt []string) []string {
	out := make([]string, 0, len(opt))
	for i := 0; i < len(opt); i += 2 {
		key := strings.ToLower(opt[i])
		if key == "hive_partitioning" || key == "hive_partition_columns" {
			continue
		}
		out = append(out, opt[i], opt[i+1])
	}
	return out
}

func findColInTableDefCaseInsensitive(cols []*plan.ColDef, name string) *plan.ColDef {
	lower := sqlcompat.ToLower(name)
	for _, col := range cols {
		if sqlcompat.ToLower(col.Name) == lower {
			return col
		}
	}
	return nil
}
