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

	"github.com/gogo/protobuf/proto"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect/mysql"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
)

func getPreparePlan(ctx CompilerContext, stmt tree.Statement) (*Plan, *Query, error) {
	if s, ok := stmt.(*tree.Insert); ok {
		if _, ok := s.Rows.Select.(*tree.ValuesClause); ok {
			p, err := BuildPlan(ctx, stmt, true)
			return p, nil, err
		}
	} else if s, ok := stmt.(*tree.Replace); ok {
		if _, ok := s.Rows.Select.(*tree.ValuesClause); ok {
			p, err := BuildPlan(ctx, stmt, true)
			return p, nil, err
		}
	}

	switch stmt := stmt.(type) {
	case *tree.ShowWarnings, *tree.ShowErrors:
		return nil, nil, moerr.NewUnsupportedPS(ctx.GetContext())
	case *tree.Select, *tree.ParenSelect,
		*tree.Update, *tree.Delete, *tree.Insert,
		*tree.ShowDatabases, *tree.ShowTables, *tree.ShowSequences, *tree.ShowColumns,
		*tree.ShowCreateDatabase, *tree.ShowCreateTable:
		opt := NewPrepareOptimizer(ctx)
		optimized, err := opt.Optimize(stmt, true)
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
	default:
		p, err := BuildPlan(ctx, stmt, true)
		return p, nil, err
	}
}

func buildPrepare(stmt tree.Prepare, ctx CompilerContext) (*Plan, error) {
	// Views belong to the statement currently being built. Pure DDL builders
	// do not set them, so clear the previous statement's dependencies.
	ctx.SetViews(nil)

	var preparedStmt tree.Statement
	var parameters *tree.ParameterRange
	var stmtName string

	switch pstmt := stmt.(type) {
	case *tree.PrepareStmt:
		stmtName = string(pstmt.Name)
		preparedStmt = pstmt.Stmt
		parameters = pstmt.Parameters

	case *tree.PrepareString:
		v, err := ctx.ResolveVariable("lower_case_table_names", true, false)
		if err != nil {
			v = int64(1)
		}
		sqlMode := ""
		if mode, modeErr := ctx.ResolveVariable("sql_mode", true, false); modeErr == nil {
			if modeStr, ok := mode.(string); ok {
				sqlMode = mysql.SessionSQLModeForParser(modeStr)
			}
		}
		stmts, paramCount, err := mysql.ParseWithSQLModeAndParamCount(ctx.GetContext(), pstmt.Sql, v.(int64), sqlMode)
		if err != nil {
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
		parameters = &tree.ParameterRange{First: 1, Count: paramCount}
	}

	return buildPreparedStatementWithProof(ctx, preparedStmt, func(stmt tree.Statement, slots *map[int]int) (*Plan, error) {
		preparePlan, transientQuery, err := getPreparePlan(ctx, stmt)
		if err != nil {
			return nil, err
		}
		return finishPreparePlan(ctx, stmtName, stmt, preparePlan, transientQuery, nil, parameters, slots)
	})
}

// BuildPublishedViewPrepare finalizes the binding paired with this PREPARE
// attempt. Every parameter-proof retry has to bind the views afresh.
func BuildPublishedViewPrepare(ctx CompilerContext, name string, stmt *tree.Select, parameters *tree.ParameterRange, bind func(*tree.Select) (*PublishedViewBindingPlan, error)) (*Plan, error) {
	return buildPreparedStatementWithProof(ctx, stmt, func(stmt tree.Statement, slots *map[int]int) (*Plan, error) {
		bound, err := bind(stmt.(*tree.Select))
		if err != nil {
			return nil, err
		}
		return finishPreparePlan(ctx, name, stmt, bound.Plan, nil, bound.Requirements, parameters, slots)
	})
}

func buildPreparedStatementWithProof(ctx CompilerContext, preparedStmt tree.Statement, build func(tree.Statement, *map[int]int) (*Plan, error)) (*Plan, error) {
	params, _ := ctx.GetContext().Value(queryPublicationPrepareParamsKey{}).(*queryPublicationPrepareParams)
	if params != nil && params.proc != nil {
		if bound := params.proc.GetPrepareParams(); bound != nil && bound.Length() > 0 {
			return buildQueryPublicationPreparedStatement(ctx, preparedStmt, params, bound.Length(), build)
		}
	}
	return build(PreparedStatementForBinding(ctx.GetContext(), preparedStmt), nil)
}

// PreparedStatementForBinding gives the binder a private tree for parameterized
// queries that can be rebound. Qualification mutates expressions in place,
// including the expressions that name columns in derived tables. Preserve the
// original parser ordinals and rewrites, just as for publication proof retries.
// Only planning (including compile retry) needs the copy, never a cache hit.
func PreparedStatementForBinding(ctx context.Context, stmt tree.Statement) tree.Statement {
	if _, ok := ctx.Value(integerEqualityContextKey{}).(integerEqualityBinding); !ok {
		return stmt
	}
	switch s := stmt.(type) {
	case *tree.Select, *tree.ParenSelect, *tree.Update, *tree.Delete, *tree.Merge,
		*tree.ExplainStmt, *tree.ExplainAnalyze, *tree.ExplainPhyPlan:
	case *tree.Insert:
		// Don't copy bulk VALUES payloads for ordinary parameterized inserts.
		if _, values := s.Rows.Select.(*tree.ValuesClause); values && s.With == nil && !s.HasReturning() && len(s.OnDuplicateUpdate) == 0 {
			return stmt
		}
	case *tree.Replace:
		if _, values := s.Rows.Select.(*tree.ValuesClause); values {
			return stmt
		}
	default:
		return stmt
	}
	return cloneTreeNodeWithContext(ctx, stmt)
}

func buildQueryPublicationPreparedStatement(
	ctx CompilerContext, stmt tree.Statement, params *queryPublicationPrepareParams,
	paramCount int, build func(tree.Statement, *map[int]int) (*Plan, error),
) (*Plan, error) {
	baseContext := ctx.GetContext()
	snapshot := ctx.GetSnapshot()
	subscription := ctx.GetQueryingSubscription()
	var allowed map[queryPublicationParamCast]struct{}

	// Try all eligible casts first, then only the casts proved by that plan.
	// A retry must start from the same AST and prove its casts against the execution parameter slots.
	for range 2 {
		proof := &queryPublicationParamProof{used: make(map[queryPublicationParamCast]struct{}), allowed: allowed}
		var slots map[int]int
		planned, err := func() (*Plan, error) {
			params.proof = proof
			defer func() { params.proof = nil }()
			return build(cloneTreeNodeWithContext(ctx.GetContext(), stmt), &slots)
		}()
		if len(proof.used) == 0 {
			return planned, err
		}
		allProven := err == nil && proof.retainProven(params.proc, slots)
		if allProven && len(slots) == paramCount {
			return planned, nil
		}
		ctx.SetContext(baseContext)
		ctx.SetSnapshot(snapshot)
		ctx.SetQueryingSubscription(subscription)
		ctx.SetViews(nil)
		if err := baseContext.Err(); err != nil {
			return nil, err
		}
		if err != nil || allProven || len(proof.used) == 0 {
			break
		}
		allowed = proof.used
	}
	return build(cloneTreeNodeWithContext(ctx.GetContext(), stmt), nil)
}

func finishPreparePlan(ctx CompilerContext, stmtName string, preparedStmt tree.Statement, preparePlan *Plan, transientQuery *Query, requirements []PublishedViewBindingRequirement, parameters *tree.ParameterRange, paramSlots *map[int]int) (*Plan, error) {
	preparePlan.IsPrepare = true
	schemas, paramTypes, err := resetPreparePlan(ctx, preparePlan, transientQuery, parameters, paramSlots)
	if err != nil {
		return nil, err
	}
	if len(requirements) == 0 {
		viewSchemas, err := collectPrepareViewSchemas(ctx)
		if err != nil {
			return nil, err
		}
		schemas = appendPrepareSchemas(schemas, viewSchemas...)
	} else {
		for _, r := range requirements {
			schemas = appendPrepareSchemas(schemas, &plan.ObjectRef{
				Db: int64(r.DatabaseID), Schema: int64(r.DatabaseID), Obj: int64(r.TableID), Server: int64(r.Version),
				SchemaName: r.Database, ObjName: r.Name, SubscriptionName: r.Alias,
				PubInfo: &plan.PubInfo{TenantId: int32(r.Publisher)},
			})
		}
	}
	ddlSchemas, err := collectPrepareDdlSchemas(ctx, preparedStmt, preparePlan)
	if err != nil {
		return nil, err
	}
	schemas = appendPrepareSchemas(schemas, ddlSchemas...)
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

func collectPrepareDdlSchemas(ctx CompilerContext, stmt tree.Statement, preparePlan *Plan) ([]*plan.ObjectRef, error) {
	var tableNames []*tree.TableName
	var schemas []*plan.ObjectRef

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
	addRenameTarget := func(source *tree.TableName, rename *tree.AlterOptionTableName) {
		if source == nil || rename == nil || rename.Name == nil {
			return
		}
		target := rename.Name.ToTableName()
		// The current rename planner and executor only consume the target object
		// name. The operation remains in the source table's database even when
		// the SQL spells an explicit target database.
		target.SchemaName = source.SchemaName
		tableNames = append(tableNames, &target)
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
		for _, option := range ddl.Options {
			if rename, ok := option.(*tree.AlterOptionTableName); ok {
				addRenameTarget(ddl.Table, rename)
			}
			if add, ok := option.(*tree.AlterOptionAdd); ok {
				if fk, ok := add.Def.(*tree.ForeignKey); ok {
					addForeignKey(fk)
				}
			}
		}
	case *tree.RenameTable:
		for _, alterTable := range ddl.AlterTables {
			tableNames = append(tableNames, alterTable.Table)
			for _, option := range alterTable.Options {
				if rename, ok := option.(*tree.AlterOptionTableName); ok {
					addRenameTarget(alterTable.Table, rename)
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
	case *tree.CreateTable:
		tableNames = append(tableNames, &ddl.Table)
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
		if err := addDatabaseSchema(string(ddl.CreateTable.Table.SchemaName)); err != nil {
			return nil, err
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
		objRef, tableDef, err := ctx.Resolve(databaseName, name, nil)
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
			objRef, tableDef, err := ctx.Resolve(databaseName, tableName, nil)
			if err != nil {
				return nil, err
			}
			if objRef == nil || tableDef == nil {
				return nil, moerr.NewNoSuchTable(ctx.GetContext(), databaseName, tableName)
			}
			schemas = appendPrepareSchemas(schemas, prepareSchemaRef(objRef, tableDef))
		}
		for _, fk := range createTable.GetFksReferToMe() {
			objRef, tableDef, err := ctx.Resolve(fk.GetDb(), fk.GetTable(), nil)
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

func collectPrepareViewSchemas(ctx CompilerContext) ([]*plan.ObjectRef, error) {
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
		objRef, tableDef, err := ctx.Resolve(databaseName, tableName, snapshot)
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

func samePrepareSchema(left, right *plan.ObjectRef) bool {
	if left == nil || right == nil {
		return false
	}
	sameTenant := (left.PubInfo == nil && right.PubInfo == nil) ||
		(left.PubInfo != nil && right.PubInfo != nil &&
			left.PubInfo.GetTenantId() == right.PubInfo.GetTenantId())
	sameSubscription := left.SubscriptionName == right.SubscriptionName
	sameSnapshot := proto.Equal(left.Snapshot, right.Snapshot)
	sameID := sameTenant && sameSubscription && sameSnapshot &&
		left.Obj != 0 && right.Obj != 0 && left.Db == right.Db && left.Obj == right.Obj
	sameName := sameTenant && sameSubscription && sameSnapshot &&
		left.SchemaName == right.SchemaName && left.ObjName == right.ObjName
	return sameID || sameName
}

func appendPrepareSchemas(schemas []*plan.ObjectRef, refs ...*plan.ObjectRef) []*plan.ObjectRef {
	for _, ref := range refs {
		if ref == nil {
			continue
		}
		duplicate := false
		for _, schema := range schemas {
			if samePrepareSchema(schema, ref) {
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
		item.Value, err = binder.baseBindExpr(assignment.Value, 0, true)
		if err != nil {
			return nil, nil, err
		}
		if assignment.Reserved != nil {
			item.Reserved, err = binder.baseBindExpr(assignment.Reserved, 0, true)
			if err != nil {
				return nil, nil, err
			}
		}
		SanitizePlanExprCollations(item.Value, item.Reserved)
		items[idx] = item
	}

	setVariables := &plan.SetVariables{
		Items: items,
	}
	sanitizeQueryPlanCollations(builder.qry)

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
