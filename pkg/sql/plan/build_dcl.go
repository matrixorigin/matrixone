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
	"math"
	"strings"

	"github.com/gogo/protobuf/proto"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	sqliceberg "github.com/matrixorigin/matrixone/pkg/sql/iceberg"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect/mysql"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
)

// CheckPrepareStatement checks the top-level statement before planning. Frontend
// handlers need an explicit prepared execution path (a real plan or a carrier
// in getPreparePlan). Engine statements still go through their normal builders.
func CheckPrepareStatement(ctx context.Context, stmt tree.Statement) error {
	switch s := stmt.(type) {
	case nil, *tree.EmptyStmt:
		return moerr.NewParseError(ctx, "prepared statement is empty")
	case *tree.PrepareStmt, *tree.PrepareString, *tree.PrepareVar, *tree.Execute, *tree.Deallocate, *tree.Reset,
		*tree.ShowTableSize:
		return moerr.NewUnsupportedPS(ctx)
	case *tree.BeginTransaction, *tree.CommitTransaction, *tree.RollbackTransaction:
		// resetPreparePlan rejects TCL plans. Check before planning so both
		// SQL PREPARE and binary COM_STMT_PREPARE report ER_UNSUPPORTED_PS.
		return moerr.NewUnsupportedPS(ctx)
	case *tree.LockTableStmt, *tree.UnLockTableStmt:
		// MySQL 8.0 rejects prepared table locks. The lock builder
		// still validates table existence when invoked through BuildPlan.
		return moerr.NewUnsupportedPS(ctx)
	case *tree.CreateExtension, *tree.LoadExtension:
		return newUnsupportedExtensionError(ctx)
	case *tree.SetVar, *tree.Do, *tree.ShowVariables, *tree.ShowCollation, *tree.ExplainStmt,
		*tree.CreateAccount, *tree.AlterAccount, *tree.DropAccount,
		*tree.CreatePitr, *tree.DropPitr, *tree.CreateCDC, *tree.DropCDC, *tree.CloneTable,
		*tree.AnalyzeStmt, *tree.ShowPublications, *tree.ShowPublicationCoverage,
		*tree.CreatePublication, *tree.AlterPublication, *tree.DropPublication,
		*tree.DataBranchCreateTable, *tree.DataBranchCreateDatabase, *tree.DataBranchDiff,
		*tree.DataBranchMerge, *tree.DataBranchPick, *tree.DataBranchDeleteTable, *tree.DataBranchDeleteDatabase:
		return nil
	case *tree.CallStmt:
		if sqliceberg.IsBuiltinProcedure(s) {
			return nil
		}
		return moerr.NewUnsupportedPS(ctx)
	default:
		kind := stmt.StmtKind()
		// The parser also builds stored-program blocks, which are only valid
		// inside a stored program.
		if kind == tree.StmtKindUndefined {
			return moerr.NewParseError(ctx, "expected a standalone statement to prepare")
		}
		if kind.ExecLocation() == tree.EXEC_IN_FRONTEND {
			return moerr.NewUnsupportedPS(ctx)
		}
		return nil
	}
}

func getPreparePlan(ctx CompilerContext, stmt tree.Statement, planningInput *PlanningInput) (*Plan, *Query, error) {
	if state, _ := ctx.GetContext().Value(viewSchemaContextKey{}).(*viewSchemaDerivation); state != nil && state.planning {
		switch source := stmt.(type) {
		case *tree.Select, *tree.ParenSelect:
		case *tree.CreateTable:
			if !source.IsAsSelect || source.AsSource == nil {
				return nil, nil, moerr.NewNotSupported(ctx.GetContext(), "view schema planning requires SELECT or CTAS")
			}
		default:
			return nil, nil, moerr.NewNotSupported(ctx.GetContext(), "view schema planning requires SELECT or CTAS")
		}
	}
	if err := CheckPrepareStatement(ctx.GetContext(), stmt); err != nil {
		return nil, nil, err
	}
	if s, ok := stmt.(*tree.Insert); ok {
		if _, ok := s.Rows.Select.(*tree.ValuesClause); ok {
			p, err := BuildPlan(ctx, stmt, true, nil)
			return p, nil, err
		}
	} else if s, ok := stmt.(*tree.Replace); ok {
		if _, ok := s.Rows.Select.(*tree.ValuesClause); ok {
			p, err := BuildPlan(ctx, stmt, true, nil)
			return p, nil, err
		}
	}

	switch stmt := stmt.(type) {
	case *tree.Select, *tree.ParenSelect,
		*tree.ExplainStmt, *tree.ExplainAnalyze, *tree.ExplainPhyPlan,
		*tree.Update, *tree.Delete, *tree.Insert, *tree.MultiInsert,
		*tree.ShowDatabases, *tree.ShowTables, *tree.ShowSequences, *tree.ShowColumns,
		*tree.ShowCreateDatabase, *tree.ShowCreateTable:
		opt := NewPrepareOptimizer(ctx)
		optimized, err := opt.OptimizeWithExecutionOwner(stmt, true, planningInput, executionOwnerOf(stmt))
		if err != nil {
			return nil, nil, err
		}
		return &Plan{
			Plan: &Plan_Query{
				Query: optimized,
			},
		}, nil, nil
	case *tree.SetVar:
		return buildSetVariablesWithQuery(stmt, ctx, true)
	case *tree.Do:
		// DO and SET retain their scalar expressions for frontend execution.
		// Bind DO's expressions here to derive parameter and schema metadata.
		assignments := make([]*tree.VarAssignmentExpr, len(stmt.Exprs))
		for i, item := range stmt.Exprs {
			assignments[i] = &tree.VarAssignmentExpr{Value: item.Expr}
		}
		return buildSetVariablesWithQuery(tree.NewSetVar(assignments), ctx, true)
	case *tree.CloneTable:
		if stmt.ToAccountOpt != nil && !stmt.IsRestore {
			p, err := buildPrepareCloneTableWithAccount(stmt, ctx)
			return p, nil, err
		}
		p, err := BuildPlan(ctx, stmt, true, nil)
		return p, nil, err
	case *tree.ShowPublications:
		if stmt.Like != nil {
			switch pattern := stmt.Like.Right.(type) {
			case *tree.ParamExpr:
				if pattern.Offset != 1 {
					return nil, nil, moerr.NewInvalidInput(ctx.GetContext(), "SHOW PUBLICATIONS requires one LIKE parameter")
				}
			case *tree.NumVal:
				if pattern.Kind() != tree.Str {
					return nil, nil, moerr.NewNotSupported(ctx.GetContext(),
						"prepared SHOW PUBLICATIONS requires a string literal or parameter marker LIKE pattern")
				}
			default:
				return nil, nil, moerr.NewNotSupported(ctx.GetContext(),
					"prepared SHOW PUBLICATIONS requires a string literal or parameter marker LIKE pattern")
			}
		}
		return &Plan{}, nil, nil
	case *tree.AnalyzeStmt,
		*tree.CreatePublication, *tree.AlterPublication, *tree.DropPublication,
		*tree.ShowPublicationCoverage,
		*tree.DataBranchCreateTable, *tree.DataBranchCreateDatabase,
		*tree.DataBranchDiff, *tree.DataBranchMerge, *tree.DataBranchPick,
		*tree.DataBranchDeleteTable, *tree.DataBranchDeleteDatabase:
		// These statements are executed entirely by the frontend. Keep an inner
		// plan as the prepared-statement carrier, but do not make the engine
		// compile it.
		return &Plan{}, nil, nil
	default:
		p, err := BuildPlan(ctx, stmt, true, nil)
		return p, nil, err
	}
}

// executionOwnerOf extracts the genuinely executable SELECT identity from a
// prepared statement body: the SELECT itself, or the parenthesized wrapper's
// body that actually owns the Ep. Every other statement type stays neutral.
func executionOwnerOf(stmt tree.Statement) *tree.Select {
	switch s := stmt.(type) {
	case *tree.Select:
		return s
	case *tree.ParenSelect:
		return s.Select
	}
	return nil
}

func buildPrepare(stmt tree.Prepare, ctx CompilerContext, planningInput *PlanningInput) (*Plan, error) {
	// Views belong to the statement currently being built. Query/DML builders
	// replace this state, but pure DDL builders do not, so clear the previous
	// statement's dependencies before planning this PREPARE.
	ctx.SetViews(nil)

	var preparePlan *Plan
	var preparedStmt tree.Statement
	var transientQuery *Query
	var err error
	var stmtName string
	var sourceParameterCount int

	switch pstmt := stmt.(type) {
	case *tree.PrepareStmt:
		stmtName = string(pstmt.Name)
		preparedStmt = pstmt.Stmt
		sourceParameterCount = tree.ParameterCount(preparedStmt)
		preparePlan, transientQuery, err = getPreparePlan(ctx, pstmt.Stmt, planningInput)
		if err != nil {
			return nil, err
		}
		preparePlan.IsPrepare = true

	case *tree.PrepareString:
		var v interface{}
		v, err = ctx.ResolveVariable("lower_case_table_names", true, false)
		if err != nil {
			v = int64(1)
		}
		sqlMode := ""
		if mode, modeErr := ctx.ResolveVariable("sql_mode", true, false); modeErr == nil {
			if modeStr, ok := mode.(string); ok {
				sqlMode = mysql.SessionSQLModeForParser(modeStr)
			}
		}
		stmts, err := mysql.ParseWithSQLMode(ctx.GetContext(), pstmt.Sql, v.(int64), sqlMode)
		if err != nil {
			// Same parse-error normalization as the frontend prepare path:
			// report inner syntax failures as ER_PARSE_ERROR (1064/42000)
			// rather than an untyped parser value that surfaces as 1105.
			if _, positioned := err.(mysql.PositionedErr); positioned {
				err = moerr.NewParseError(ctx.GetContext(), err.Error())
			}
			return nil, err
		}
		defer func() {
			for _, s := range stmts {
				s.Free()
			}
		}()
		if len(stmts) > 1 {
			return nil, moerr.NewInvalidInput(ctx.GetContext(), "cannot prepare multi statements")
		}
		stmtName = string(pstmt.Name)
		preparedStmt = stmts[0]
		sourceParameterCount = tree.ParameterCount(preparedStmt)
		preparePlan, transientQuery, err = getPreparePlan(ctx, stmts[0], nil)
		if err != nil {
			return nil, err
		}
		preparePlan.IsPrepare = true
	}

	schemas, paramTypes, err := resetPreparePlan(ctx, preparePlan, transientQuery, sourceParameterCount)
	if err != nil {
		return nil, err
	}
	if dataBranchParamTypes, err := dataBranchPickPrepareParamTypes(ctx, preparedStmt); err != nil {
		return nil, err
	} else if dataBranchParamTypes != nil {
		paramTypes = dataBranchParamTypes
	}
	// Frontend SHOW has no query plan for resetPreparePlan to inspect.
	if show, ok := preparedStmt.(*tree.ShowPublications); ok && show.Like != nil {
		if _, parameterized := show.Like.Right.(*tree.ParamExpr); parameterized {
			paramTypes = []int32{int32(types.T_varchar)}
		}
	}
	// SHOW VARIABLES evaluates its WHERE predicate in the frontend from the
	// stored AST, so its queryless DDL carrier must still advertise the marker
	// slots recovered from that AST; the frontend substitutes each slot's
	// bound value at execution time. The LIKE filter formats raw AST text and
	// cannot consume a marker, so reject that form instead of succeeding with
	// a silently dropped parameter count.
	if show, ok := preparedStmt.(*tree.ShowVariables); ok && sourceParameterCount > 0 {
		if show.Where != nil && show.Like == nil {
			paramTypes = make([]int32, sourceParameterCount)
			for i := range paramTypes {
				paramTypes[i] = int32(types.T_varchar)
			}
		} else {
			return nil, moerr.NewInvalidInput(ctx.GetContext(),
				"SHOW VARIABLES parameter markers are supported only in the WHERE clause")
		}
	}
	// SHOW COLLATION runs entirely in the frontend from its stored AST and
	// keeps no query plan here, so its filters cannot bind an EXECUTE
	// parameter: reject markers instead of succeeding with a silently dropped
	// parameter count.
	if _, ok := preparedStmt.(*tree.ShowCollation); ok && sourceParameterCount > 0 {
		return nil, moerr.NewInvalidInput(ctx.GetContext(),
			"SHOW COLLATION filters do not support parameter markers")
	}
	state, _ := ctx.GetContext().Value(viewSchemaContextKey{}).(*viewSchemaDerivation)
	ddl := preparePlan.GetDdl()
	// CREATE/ALTER VIEW collect their bound definition dependencies together
	// with the DDL target below. The name-only keys cannot resolve private
	// intermediate Views in the subscriber's catalog.
	viewDDL := ddl.GetCreateView() != nil || ddl.GetAlterView() != nil
	if (state != nil && state.planning) ||
		!viewDDL && !hasPublishedViewReferences(preparePlan.GetQuery()) && !hasPublishedViewReferences(transientQuery) {
		viewSchemas, err := collectPrepareViewSchemas(ctx)
		if err != nil {
			return nil, err
		}
		schemas = appendPrepareSchemas(schemas, viewSchemas...)
	}
	ddlSchemas, err := collectPrepareDdlSchemas(ctx, preparedStmt, preparePlan)
	if err != nil {
		return nil, err
	}
	schemas = appendPrepareSchemas(schemas, ddlSchemas...)
	analyzeSchemas, err := collectPrepareAnalyzeSchemas(ctx, preparedStmt)
	if err != nil {
		return nil, err
	}
	schemas = appendPrepareSchemas(schemas, analyzeSchemas...)
	if len(paramTypes) > math.MaxUint16 {
		return nil, moerr.NewErrTooManyParameter(ctx.GetContext())
	}

	prepare := &plan.Prepare{
		Name:       stmtName,
		Schemas:    schemas,
		Plan:       preparePlan,
		ParamTypes: paramTypes,
	}

	return &Plan{
		Plan: &plan.Plan_Dcl{
			Dcl: &plan.DataControl{
				DclType: plan.DataControl_PREPARE,
				Control: &plan.DataControl_Prepare{
					Prepare: prepare,
				},
			},
		},
	}, nil
}

// dataBranchPickPrepareParamTypes returns the parameter metadata for DATA
// BRANCH PICK value keys. These statements execute in the frontend and have no
// query plan for resetPreparePlan to inspect.
func dataBranchPickPrepareParamTypes(ctx CompilerContext, stmt tree.Statement) ([]int32, error) {
	pick, ok := stmt.(*tree.DataBranchPick)
	if !ok || pick.Keys == nil {
		return nil, nil
	}

	if pick.Keys.Type == tree.PickKeysSubquery {
		if dataBranchPickSubqueryHasParams(pick.Keys.Select) {
			return nil, moerr.NewNotSupported(ctx.GetContext(),
				"prepared DATA BRANCH PICK KEYS subqueries do not support parameter markers")
		}
		return nil, nil
	}
	if pick.Keys.Type != tree.PickKeysValues {
		return nil, nil
	}

	paramTypes := make([]int32, 0, len(pick.Keys.KeyExprs))
	for _, expr := range pick.Keys.KeyExprs {
		if err := collectDataBranchPickValueParamTypes(ctx, expr, &paramTypes); err != nil {
			return nil, err
		}
	}
	return paramTypes, nil
}

// Value keys are materialized recursively: the outer expression list holds
// rows and each tuple holds its primary-key components. Collect parameter
// metadata in that same lexical order so its positions match execution.
func collectDataBranchPickValueParamTypes(
	ctx CompilerContext,
	expr tree.Expr,
	paramTypes *[]int32,
) error {
	switch expr := expr.(type) {
	case *tree.ParenExpr:
		return collectDataBranchPickValueParamTypes(ctx, expr.Expr, paramTypes)
	case *tree.Tuple:
		for _, elem := range expr.Exprs {
			if err := collectDataBranchPickValueParamTypes(ctx, elem, paramTypes); err != nil {
				return err
			}
		}
	case *tree.ParamExpr:
		if expr.Offset != len(*paramTypes)+1 {
			return moerr.NewInternalError(ctx.GetContext(), "offset not match")
		}
		*paramTypes = append(*paramTypes, int32(types.T_varchar))
	}
	return nil
}

func dataBranchPickSubqueryHasParams(selectStmt *tree.Select) bool {
	if selectStmt == nil {
		return false
	}
	fmtCtx := tree.NewFmtCtx(dialect.MYSQL, tree.WithSingleQuoteString())
	selectStmt.Format(fmtCtx)
	scanner := mysql.NewScanner(dialect.MYSQL, fmtCtx.String())
	defer mysql.PutScanner(scanner)
	previousToken := 0
	for {
		token, _ := scanSQLToken(scanner, &previousToken)
		switch token {
		case mysql.VALUE_ARG:
			return true
		case 0, mysql.LEX_ERROR:
			return false
		}
	}
}

func collectPrepareAnalyzeSchemas(ctx CompilerContext, stmt tree.Statement) ([]*plan.ObjectRef, error) {
	analyze, ok := stmt.(*tree.AnalyzeStmt)
	if !ok {
		return nil, nil
	}
	if len(analyze.Entries) == 0 {
		return nil, moerr.NewInternalError(ctx.GetContext(), "ANALYZE TABLE requires at least one table")
	}

	var schemas []*plan.ObjectRef
	for _, entry := range analyze.Entries {
		if entry == nil || entry.Table == nil {
			return nil, moerr.NewInternalError(ctx.GetContext(), "ANALYZE TABLE requires a table")
		}
		databaseName := string(entry.Table.Schema())
		if databaseName == "" {
			databaseName = ctx.DefaultDatabase()
		}
		if databaseName == "" {
			return nil, moerr.NewNoDB(ctx.GetContext())
		}
		tableName := string(entry.Table.Name())

		var snapshot *Snapshot
		var err error
		if entry.Table.AtTsExpr != nil {
			snapshot, err = getTimeStampByTsHint(ctx, entry.Table.AtTsExpr)
			if err != nil {
				return nil, err
			}
		}
		objRef, tableDef, err := ctx.Resolve(databaseName, tableName, snapshot, nil)
		if err != nil {
			return nil, err
		}
		if objRef == nil || tableDef == nil {
			return nil, moerr.NewNoSuchTable(ctx.GetContext(), databaseName, tableName)
		}

		if len(entry.Cols) == 0 {
			hasVisibleColumn := false
			for _, col := range tableDef.Cols {
				if !col.Hidden {
					hasVisibleColumn = true
					break
				}
			}
			if !hasVisibleColumn {
				return nil, moerr.NewInternalErrorf(ctx.GetContext(),
					"ANALYZE TABLE: no visible columns found for table %s", tableName)
			}
		} else {
			for _, column := range entry.Cols {
				columnName := string(column)
				colDef := FindColumn(tableDef.Cols, columnName)
				if colDef == nil || colDef.Hidden {
					return nil, moerr.NewBadFieldErrorf(ctx.GetContext(),
						"invalid input: column %s does not exist", columnName)
				}
			}
		}

		schemas = appendPrepareSchemas(schemas,
			prepareSchemaRefWithSnapshot(objRef, tableDef, snapshot))
	}
	return schemas, nil
}

func collectPrepareDdlSchemas(ctx CompilerContext, stmt tree.Statement, preparePlan *Plan) ([]*plan.ObjectRef, error) {
	var tableNames []*tree.TableName
	var schemas []*plan.ObjectRef
	temporaryTargets := make(map[*tree.TableName]bool)
	resolveTable := ctx.Resolve

	addTableNames := func(names tree.TableNames) {
		for _, name := range names {
			tableNames = append(tableNames, name)
		}
	}
	addForeignKey := func(fk *tree.ForeignKey) {
		if fk != nil && fk.Refer != nil {
			tableNames = append(tableNames, fk.Refer.TableName)
		}
	}
	addRenameTarget := func(source *tree.TableName, rename *tree.AlterOptionTableName, temporary bool) {
		if source == nil || rename == nil || rename.Name == nil {
			return
		}
		target := rename.Name.ToTableName()
		// The current rename planner and executor only consume the target object
		// name. The operation remains in the source table's database even when
		// the SQL spells an explicit target database.
		target.SchemaName = source.SchemaName
		tableNames = append(tableNames, &target)
		if temporary {
			temporaryTargets[&target] = true
		}
	}
	addQuerySchemas := func(selectStmt *tree.Select) error {
		if selectStmt == nil {
			return nil
		}
		queryPlan, err := bindAndOptimizeSelectQuery(plan.Query_SELECT, ctx, selectStmt, true, true)
		if err != nil {
			return err
		}
		querySchemas, _, err := ResetPreparePlan(ctx, queryPlan)
		if err != nil {
			return err
		}
		schemas = appendPrepareSchemas(schemas, querySchemas...)
		return nil
	}
	addDatabaseSchema := func(databaseName string) error {
		if databaseName == "" {
			databaseName = ctx.DefaultDatabase()
		}
		var databaseID uint64
		var err error
		if ctx.DatabaseExists(databaseName, nil) {
			databaseID, err = ctx.GetDatabaseId(databaseName, nil)
			if err != nil {
				return err
			}
		}
		schemas = appendPrepareSchemas(schemas, &plan.ObjectRef{
			Db:         int64(databaseID),
			Schema:     int64(databaseID),
			SchemaName: databaseName,
		})
		return nil
	}

	switch ddl := stmt.(type) {
	case *tree.AlterTable:
		tableNames = append(tableNames, ddl.Table)
		temporary := preparePlan.GetDdl().GetAlterTable().GetTableDef().GetIsTemporary()
		for _, option := range ddl.Options {
			if rename, ok := option.(*tree.AlterOptionTableName); ok {
				addRenameTarget(ddl.Table, rename, temporary)
			}
			if add, ok := option.(*tree.AlterOptionAdd); ok {
				if fk, ok := add.Def.(*tree.ForeignKey); ok {
					addForeignKey(fk)
				}
			}
		}
	case *tree.RenameTable:
		// Dependencies must use the same persisted namespace as buildRenameTable,
		// including destinations that do not exist yet but have temporary aliases.
		resolveTable = ctx.ResolveWithoutTemporaryAlias
		for _, alterTable := range ddl.AlterTables {
			tableNames = append(tableNames, alterTable.Table)
			for _, option := range alterTable.Options {
				if rename, ok := option.(*tree.AlterOptionTableName); ok {
					addRenameTarget(alterTable.Table, rename, false)
				}
			}
		}
	case *tree.CreateIndex:
		tableNames = append(tableNames, ddl.Table)
	case *tree.DropIndex:
		tableNames = append(tableNames, ddl.TableName)
	case *tree.TruncateTable:
		tableNames = append(tableNames, ddl.Name)
	case *tree.DropTable:
		addTableNames(ddl.Names)
	case *tree.DropView:
		addTableNames(ddl.Names)
	case *tree.DropPropertyGraph:
		tableNames = append(tableNames, ddl.Name)
	case *tree.CreatePropertyGraph:
		tableNames = append(tableNames, ddl.Name)
	case *tree.DropSequence:
		addTableNames(ddl.Names)
	case *tree.AlterSequence:
		tableNames = append(tableNames, ddl.Name)
	case *tree.AlterView:
		tableNames = append(tableNames, ddl.Name)
		if err := addQuerySchemas(ddl.AsSource); err != nil {
			return nil, err
		}
	case *tree.CreateView:
		tableNames = append(tableNames, ddl.Name)
		if err := addQuerySchemas(ddl.AsSource); err != nil {
			return nil, err
		}
	case *tree.RefreshMaterializedView:
		tableNames = append(tableNames, ddl.Name)
	case *tree.CreateTable:
		tableNames = append(tableNames, &ddl.Table)
		if ddl.Temporary {
			temporaryTargets[&ddl.Table] = true
		}
		if ddl.IsAsLike {
			tableNames = append(tableNames, &ddl.LikeTableName)
		}
		for _, def := range ddl.Defs {
			if fk, ok := def.(*tree.ForeignKey); ok {
				addForeignKey(fk)
			}
		}
	case *tree.CloneTable:
		if clone := preparePlan.GetDdl().GetCloneTable(); clone != nil {
			schemas = appendPrepareSchemas(schemas, prepareSchemaRefWithSnapshot(
				clone.GetSrcObjDef(), clone.GetSrcTableDef(), clone.GetScanSnapshot()))
		}
	}

	switch ddl := stmt.(type) {
	case *tree.CreateSequence:
		if err := addDatabaseSchema(string(ddl.Name.SchemaName)); err != nil {
			return nil, err
		}
	case *tree.CloneTable:
		if ddl.ToAccountOpt == nil || ddl.IsRestore {
			if err := addDatabaseSchema(string(ddl.CreateTable.Table.SchemaName)); err != nil {
				return nil, err
			}
		}
	}

	for _, tableName := range tableNames {
		if tableName == nil {
			continue
		}
		databaseName := string(tableName.SchemaName)
		if databaseName == "" {
			databaseName = ctx.DefaultDatabase()
		}
		name := string(tableName.ObjectName)
		var objRef *plan.ObjectRef
		var tableDef *plan.TableDef
		var err error
		if temporaryTargets[tableName] {
			objRef, tableDef, err = resolveTemporaryTable(ctx, databaseName, name, nil)
		} else {
			objRef, tableDef, err = resolveTable(databaseName, name, nil, nil)
		}
		if err != nil {
			return nil, err
		}
		if objRef == nil || tableDef == nil {
			var databaseID uint64
			if ctx.DatabaseExists(databaseName, nil) {
				databaseID, err = ctx.GetDatabaseId(databaseName, nil)
				if err != nil {
					return nil, err
				}
			}
			schemas = appendPrepareSchemas(schemas, &plan.ObjectRef{
				Db:         int64(databaseID),
				Schema:     int64(databaseID),
				SchemaName: databaseName,
				ObjName:    name,
			})
			continue
		}
		schemas = appendPrepareSchemas(schemas, prepareSchemaRef(objRef, tableDef))
	}

	createTable := preparePlan.GetDdl().GetCreateTable()
	if clone := preparePlan.GetDdl().GetCloneTable(); createTable == nil && clone != nil {
		createTable = clone.GetCreateTable().GetDdl().GetCreateTable()
	}
	if createTable != nil {
		// A child table that forward-references this table can be created in any
		// database of the account after PREPARE. Track account-wide table changes
		// so FksReferToMe is rebuilt before CREATE TABLE executes.
		schemas = appendPrepareSchemas(schemas, &plan.ObjectRef{})
		for i, tableName := range createTable.GetFkTables() {
			if i >= len(createTable.GetFkDbs()) {
				return nil, moerr.NewInternalError(ctx.GetContext(), "foreign key table is missing its database")
			}
			databaseName := createTable.GetFkDbs()[i]
			objRef, tableDef, err := ctx.Resolve(databaseName, tableName, nil, nil)
			if err != nil {
				return nil, err
			}
			if objRef == nil || tableDef == nil {
				return nil, moerr.NewNoSuchTable(ctx.GetContext(), databaseName, tableName)
			}
			schemas = appendPrepareSchemas(schemas, prepareSchemaRef(objRef, tableDef))
		}
		for _, fk := range createTable.GetFksReferToMe() {
			objRef, tableDef, err := ctx.Resolve(fk.GetDb(), fk.GetTable(), nil, nil)
			if err != nil {
				return nil, err
			}
			if objRef == nil || tableDef == nil {
				return nil, moerr.NewNoSuchTable(ctx.GetContext(), fk.GetDb(), fk.GetTable())
			}
			schemas = appendPrepareSchemas(schemas, prepareSchemaRef(objRef, tableDef))
		}
	}

	return schemas, nil
}

// Published Views already record complete, account-qualified dependencies in
// the query. Resolving the old name-only View keys again would look for hidden
// intermediate Views in the subscriber (or open a subscriber's namesake).
func hasPublishedViewReferences(query *Query) bool {
	for _, ref := range query.GetViewReferences() {
		for _, step := range ref.GetViewPath() {
			if step.GetSubscriptionName() != "" {
				return true
			}
		}
	}
	return false
}

func collectPrepareViewSchemas(ctx CompilerContext) ([]*plan.ObjectRef, error) {
	if state, _ := ctx.GetContext().Value(viewSchemaContextKey{}).(*viewSchemaDerivation); state != nil && state.planning {
		// The scoped resolver already captured the full identity/snapshot chain.
		// Resolving recorded View names again in the caller's namespace can
		// mistake a publisher source for a same-named subscriber object.
		schemas := make([]*plan.ObjectRef, len(state.planDependencies))
		for i, ref := range state.planDependencies {
			schemas[i] = DeepCopyObjectRef(ref)
		}
		return schemas, nil
	}
	var schemas []*plan.ObjectRef
	for _, viewKey := range ctx.GetViews() {
		snapshot := ctx.GetSnapshot()
		databaseName, tableName, dependencySnapshot, err := ParseViewDependencyKey(viewKey)
		if err != nil {
			return nil, moerr.NewInternalErrorf(
				ctx.GetContext(), "invalid view dependency snapshot: %v", err)
		}
		if dependencySnapshot != nil {
			snapshot = dependencySnapshot
		}
		objRef, tableDef, err := ctx.Resolve(databaseName, tableName, snapshot, nil)
		if err != nil {
			return nil, err
		}
		if objRef == nil || tableDef == nil {
			return nil, moerr.NewNoSuchTable(ctx.GetContext(), databaseName, tableName)
		}
		schemas = appendPrepareSchemas(schemas, prepareSchemaRefWithSnapshot(
			objRef, tableDef, snapshot))
	}
	return schemas, nil
}

func prepareSchemaRef(objRef *plan.ObjectRef, tableDef *plan.TableDef) *plan.ObjectRef {
	return prepareSchemaRefWithSnapshot(objRef, tableDef, nil)
}

func prepareSchemaRefWithSnapshot(
	objRef *plan.ObjectRef,
	tableDef *plan.TableDef,
	snapshot *Snapshot,
) *plan.ObjectRef {
	if objRef == nil || tableDef == nil {
		return nil
	}
	ref := DeepCopyObjectRef(objRef)
	if IsSnapshotValid(snapshot) {
		ref.Snapshot = DeepCopySnapshot(snapshot)
	} else {
		ref.Snapshot = nil
	}
	ref.Server = int64(tableDef.Version)
	ref.Db = int64(tableDef.DbId)
	ref.Schema = int64(tableDef.DbId)
	ref.Obj = int64(tableDef.TblId)
	if ref.SchemaName == "" {
		ref.SchemaName = tableDef.DbName
	}
	if ref.ObjName == "" {
		ref.ObjName = tableDef.Name
	}
	return ref
}

func appendPrepareSchemas(schemas []*plan.ObjectRef, refs ...*plan.ObjectRef) []*plan.ObjectRef {
	for _, ref := range refs {
		if ref == nil {
			continue
		}
		duplicate := false
		for _, schema := range schemas {
			sameTenant := (schema.PubInfo == nil && ref.PubInfo == nil) ||
				(schema.PubInfo != nil && ref.PubInfo != nil &&
					schema.PubInfo.GetTenantId() == ref.PubInfo.GetTenantId())
			sameSubscription := schema.SubscriptionName == ref.SubscriptionName
			sameSnapshot := proto.Equal(schema.Snapshot, ref.Snapshot)
			sameID := sameTenant && sameSubscription && sameSnapshot &&
				schema.Obj != 0 && ref.Obj != 0 && schema.Db == ref.Db && schema.Obj == ref.Obj
			sameName := sameTenant && sameSubscription && sameSnapshot &&
				schema.Obj == ref.Obj &&
				schema.SchemaName == ref.SchemaName && schema.ObjName == ref.ObjName
			if sameID || sameName {
				duplicate = true
				break
			}
		}
		if !duplicate {
			schemas = append(schemas, ref)
		}
	}
	return schemas
}

func buildExecute(stmt *tree.Execute, ctx CompilerContext) (*Plan, error) {
	builder := NewQueryBuilder(plan.Query_SELECT, ctx, false, false)
	binder := NewWhereBinder(builder, &BindContext{})

	args := make([]*Expr, len(stmt.Variables))
	for idx, variable := range stmt.Variables {
		// In procedure EXECUTE USING, a same-named local supplies the
		// value and type. The parameter builder resolves both at execution.
		name := strings.ToLower(variable.Name)
		if !variable.System && storedProcedureVariableScope(ctx.GetContext(), name) >= 0 {
			local := *variable
			local.Name = StoredProcedureVariablePrefix + name
			typ, _ := binder.resolveUserVariableType(&local)
			args[idx] = &Expr{Typ: typ, Expr: &plan.Expr_V{V: &plan.VarRef{Name: local.Name}}}
			continue
		}
		arg, err := binder.baseBindExpr(variable, 0, true)
		if err != nil {
			return nil, err
		}
		args[idx] = arg
	}

	execute := &plan.Execute{
		Name: string(stmt.Name),
		Args: args,
	}

	return &Plan{
		Plan: &plan.Plan_Dcl{
			Dcl: &plan.DataControl{
				DclType: plan.DataControl_EXECUTE,
				Control: &plan.DataControl_Execute{
					Execute: execute,
				},
			},
		},
	}, nil
}

func buildDeallocate(stmt *tree.Deallocate, _ CompilerContext) (*Plan, error) {
	deallocate := &plan.Deallocate{
		Name: string(stmt.Name),
	}

	return &Plan{
		Plan: &plan.Plan_Dcl{
			Dcl: &plan.DataControl{
				DclType: plan.DataControl_DEALLOCATE,
				Control: &plan.DataControl_Deallocate{
					Deallocate: deallocate,
				},
			},
		},
	}, nil
}

// BindSetVariableResultType binds the expression for type recovery after the
// frontend has evaluated and authorized it through a synthetic SELECT.
func BindSetVariableResultType(expr tree.Expr, ctx CompilerContext, prepared bool) (*Expr, error) {
	builder := NewQueryBuilder(plan.Query_SELECT, ctx, prepared, false)
	builder.zeroScalarPolicy = zeroScalarExecutable
	bindCtx := NewBindContext(builder, nil)
	binder := NewProjectionBinder(builder, bindCtx, NewHavingBinder(builder, bindCtx))
	return binder.BindExpr(expr, 0, false)
}

func buildSetVariables(stmt *tree.SetVar, ctx CompilerContext, isPrepareStmt bool) (*Plan, error) {
	p, _, err := buildSetVariablesWithQuery(stmt, ctx, isPrepareStmt)
	return p, err
}

func buildSetVariablesWithQuery(
	stmt *tree.SetVar,
	ctx CompilerContext,
	isPrepareStmt bool,
) (*Plan, *Query, error) {
	var err error
	items := make([]*plan.SetVariablesItem, len(stmt.Assignments))
	preparedSetRoots := make([]int32, 0)
	seenPreparedSetRoots := make(map[int32]struct{})

	builder := NewQueryBuilder(plan.Query_SELECT, ctx, isPrepareStmt, false)
	binder := NewWhereBinder(builder, &BindContext{})

	for idx, assignment := range stmt.Assignments {
		item := &plan.SetVariablesItem{
			System: assignment.System,
			Global: assignment.Global,
			Name:   assignment.Name,
		}
		if assignment.Value == nil {
			return nil, nil, moerr.NewInvalidInput(ctx.GetContext(), "Set statement has no value")
		}
		var subqueries []*tree.Subquery
		if isPrepareStmt {
			tree.CollectOuterSubqueries(assignment.Value, &subqueries)
		}
		if len(subqueries) != 0 {
			builder.zeroScalarPolicy = zeroScalarExecutable
			binder.preparedSetSubqueries = make(map[*tree.Subquery][]int32, len(subqueries))
		}
		retained := builder.zeroScalarRetentionGeneration
		rewritten := builder.zeroScalarRewriteGeneration
		liveRequirements := make(map[int32]zeroScalarLiveRequirement, len(builder.zeroScalarRequiredLiveNodes))
		for id, requirement := range builder.zeroScalarRequiredLiveNodes {
			liveRequirements[id] = requirement
		}
		item.Value, err = binder.baseBindExpr(assignment.Value, 0, true)
		builder.zeroScalarPolicy = zeroScalarDisabled
		boundSubqueries := binder.preparedSetSubqueries
		binder.preparedSetSubqueries = nil
		if err != nil {
			return nil, nil, err
		}
		if builder.zeroScalarRetentionGeneration != retained || builder.zeroScalarRewriteGeneration != rewritten {
			if err := validatePreparedSetScalarReplay(builder, item.Value, subqueries, boundSubqueries, liveRequirements); err != nil {
				return nil, nil, err
			}
		}
		if assignment.Reserved != nil {
			item.Reserved, err = binder.baseBindExpr(assignment.Reserved, 0, true)
			if err != nil {
				return nil, nil, err
			}
		}
		for _, subquery := range subqueries {
			for _, nodeID := range boundSubqueries[subquery] {
				if _, seen := seenPreparedSetRoots[nodeID]; seen {
					continue
				}
				seenPreparedSetRoots[nodeID] = struct{}{}
				preparedSetRoots = append(preparedSetRoots, nodeID)
			}
		}
		items[idx] = item
	}
	// Prepared SET execution replays the original expression AST. Keep every
	// bound subquery root available for dependency and parameter discovery even
	// when expression folding removes its reference from the prepared value.
	builder.qry.Steps = append(builder.qry.Steps, preparedSetRoots...)
	setVariables := &plan.SetVariables{
		Items: items,
	}

	return &Plan{
		Plan: &plan.Plan_Dcl{
			Dcl: &plan.DataControl{
				DclType: plan.DataControl_SET_VARIABLES,
				Control: &plan.DataControl_SetVariables{
					SetVariables: setVariables,
				},
			},
		},
	}, builder.qry, nil
}

// Prepared SET replays its source expression, so dependency discovery must
// retain bound subquery roots even when folding removes their value references.
func validatePreparedSetScalarReplay(
	builder *QueryBuilder,
	value *Expr,
	subqueries []*tree.Subquery,
	bound map[*tree.Subquery][]int32,
	previousLiveRequirements map[int32]zeroScalarLiveRequirement,
) error {
	cannotReplay := func() error {
		return moerr.NewNYI(builder.GetContext(),
			"prepared SET cannot retain correlated scalar LIMIT 0 source validation")
	}
	if len(subqueries) == 0 {
		return cannotReplay()
	}
	for id, requirement := range builder.zeroScalarRequiredLiveNodes {
		if requirement&^previousLiveRequirements[id] != 0 {
			return cannotReplay()
		}
	}

	boundSources := make(map[int32]*tree.Subquery)
	for _, subquery := range subqueries {
		nodeIDs := bound[subquery]
		if len(nodeIDs) == 0 {
			return cannotReplay()
		}
		for _, nodeID := range nodeIDs {
			if existing, ok := boundSources[nodeID]; ok && existing != subquery {
				return cannotReplay()
			}
			boundSources[nodeID] = subquery
		}
	}

	var visit func(*Expr) error
	visit = func(expr *Expr) error {
		if expr == nil {
			return nil
		}
		if ref := expr.GetSub(); ref != nil {
			subquery, ok := boundSources[ref.NodeId]
			if !ok || ref.Child != nil {
				return cannotReplay()
			}
			if subquery.Exists {
				if ref.Typ != plan.SubqueryRef_EXISTS && ref.Typ != plan.SubqueryRef_NOT_EXISTS {
					return cannotReplay()
				}
			} else if ref.Typ != plan.SubqueryRef_SCALAR || ref.RowSize != 1 {
				return cannotReplay()
			}
			return nil
		}
		if expr.GetDependent() != nil {
			return cannotReplay()
		}
		var children []*Expr
		if fn := expr.GetF(); fn != nil {
			children = append(children, fn.Args...)
		}
		if list := expr.GetList(); list != nil {
			children = append(children, list.List...)
		}
		if literal := expr.GetLit(); literal != nil && literal.Src != nil {
			children = append(children, literal.Src)
		}
		if window := expr.GetW(); window != nil {
			children = append(children, window.WindowFunc)
			children = append(children, window.PartitionBy...)
			for _, order := range window.OrderBy {
				if order != nil {
					children = append(children, order.Expr)
				}
			}
			if frame := window.Frame; frame != nil {
				if frame.Start != nil {
					children = append(children, frame.Start.Val)
				}
				if frame.End != nil {
					children = append(children, frame.End.Val)
				}
			}
		}
		for _, child := range children {
			if err := visit(child); err != nil {
				return err
			}
		}
		return nil
	}
	if err := visit(value); err != nil {
		return err
	}
	return nil
}

func buildCreateAccount(stmt *tree.CreateAccount, ctx CompilerContext, isPrepareStmt bool) (*Plan, error) {
	params := []tree.Expr{
		stmt.Name,
		stmt.AuthOption.AdminName,
		stmt.AuthOption.IdentifiedType.Str,
	}
	paramTypes, err := getParamTypes(params, ctx, isPrepareStmt)
	if err != nil {
		return nil, err
	}

	return &Plan{
		Plan: &plan.Plan_Dcl{
			Dcl: &plan.DataControl{
				DclType: plan.DataControl_CREATE_ACCOUNT,
				Control: &plan.DataControl_Other{
					Other: &plan.OtherDCL{
						ParamTypes: paramTypes,
					},
				},
			},
		},
	}, nil
}

func buildAlterAccount(stmt *tree.AlterAccount, ctx CompilerContext, isPrepareStmt bool) (*Plan, error) {
	params := []tree.Expr{
		stmt.Name,
		stmt.AuthOption.AdminName,
		stmt.AuthOption.IdentifiedType.Str,
	}
	paramTypes, err := getParamTypes(params, ctx, isPrepareStmt)
	if err != nil {
		return nil, err
	}

	return &Plan{
		Plan: &plan.Plan_Dcl{
			Dcl: &plan.DataControl{
				DclType: plan.DataControl_ALTER_ACCOUNT,
				Control: &plan.DataControl_Other{
					Other: &plan.OtherDCL{
						ParamTypes: paramTypes,
					},
				},
			},
		},
	}, nil
}

func buildDropAccount(stmt *tree.DropAccount, ctx CompilerContext, isPrepareStmt bool) (*Plan, error) {
	params := []tree.Expr{
		stmt.Name,
	}
	paramTypes, err := getParamTypes(params, ctx, isPrepareStmt)
	if err != nil {
		return nil, err
	}

	return &Plan{
		Plan: &plan.Plan_Dcl{
			Dcl: &plan.DataControl{
				DclType: plan.DataControl_DROP_ACCOUNT,
				Control: &plan.DataControl_Other{
					Other: &plan.OtherDCL{
						ParamTypes: paramTypes,
					},
				},
			},
		},
	}, nil
}
