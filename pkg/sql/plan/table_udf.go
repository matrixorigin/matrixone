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

package plan

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	planplugin "github.com/matrixorigin/matrixone/pkg/indexplugin/plan"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function"
)

// A RETURNS TABLE function stores the marker TABLE(K) in the catalog's
// retType, which is too narrow for the columns, and the columns in
// return_descriptor (docs/rfcs/20261214_user_defined_table_functions.md).

const tableUdfRetTypePrefix = "TABLE("

// TableUdfRetType is the catalog retType of a function returning k columns.
func TableUdfRetType(k int) string {
	return fmt.Sprintf("%s%d)", tableUdfRetTypePrefix, k)
}

// IsTableUdfRetType reports whether a catalog retType marks a table function.
func IsTableUdfRetType(retType string) bool {
	return strings.HasPrefix(strings.ToUpper(retType), tableUdfRetTypePrefix)
}

// builtinTableFunctionNames are the names buildTableFunction resolves before
// it looks for a user-defined table function. Keep in step with its switch.
var builtinTableFunctionNames = map[string]struct{}{
	"json_table": {}, "unnest": {}, "generate_series": {}, "generate_random_int64": {},
	"generate_random_float64": {}, "meta_scan": {}, "current_account": {}, moChangedTablesName: {},
	"change_watermark": {}, "table_changes": {}, "metadata_scan": {}, "processlist": {},
	"mo_sessions": {}, "mo_configurations": {}, "mo_locks": {}, "mo_transactions": {}, "mo_cache": {},
	"mo_check_constraints": {}, "mo_current_roles": {}, PropertyGraphMetadataFunctionName: {},
	subscriptionTablesFunctionName: {}, ViewColumnsFunctionName: {}, SubscriptionViewColumnsFunctionName: {},
	subscriptionColumnsFunctionName: {}, "stage_list": {}, "desc_file": {}, "moplugin_table": {},
	"parse_jsonl_data": {}, "parse_jsonl_file": {}, "esql_tvf": {}, "sql_tvf": {}, "table_stats": {},
	"mo_index_stats": {}, "load_file_chunks": {}, indexFileChunksFuncName: {}, "result_scan": {},
}

// IsBuiltinTableFunctionName reports whether a FROM-clause call of name
// resolves to a builtin, which a user-defined table function cannot shadow.
func IsBuiltinTableFunctionName(name string) bool {
	name = strings.ToLower(name)
	if _, ok := builtinTableFunctionNames[name]; ok {
		return true
	}
	_, ok := planplugin.TableFunc(name)
	return ok
}

// TableUdfColumn is one declared output column. Type is the SQL text the type
// was declared with, so width, scale, charset and ENUM values round-trip.
type TableUdfColumn struct {
	Name string `json:"name"`
	Type string `json:"type"`
}

// tableUdfReturnDescriptor is the catalog return_descriptor of a table
// function. Args keeps the declared argument types in full: the catalog's args
// column keeps only logical names (DECIMAL without precision), and a table
// function casts its arguments to the declared types.
type tableUdfReturnDescriptor struct {
	Args    []string         `json:"args"`
	Columns []TableUdfColumn `json:"columns"`
}

// EncodeTableUdfReturnDescriptor checks every declared type and returns the
// catalog return_descriptor.
func EncodeTableUdfReturnDescriptor(ctx context.Context, args tree.FunctionArgs, cols []*tree.ReturnColumn) (string, error) {
	typeText := func(typ tree.ResolvableTypeReference) (string, error) {
		if _, err := getTypeFromAst(ctx, typ); err != nil {
			return "", err
		}
		fmtCtx := tree.NewFmtCtx(dialect.MYSQL)
		typ.(*tree.T).InternalType.Format(fmtCtx)
		return fmtCtx.String(), nil
	}
	desc := tableUdfReturnDescriptor{
		Args:    make([]string, len(args)),
		Columns: make([]TableUdfColumn, len(cols)),
	}
	var err error
	for i, arg := range args {
		if desc.Args[i], err = typeText(arg.(*tree.FunctionArgDecl).Type); err != nil {
			return "", err
		}
	}
	for i, col := range cols {
		desc.Columns[i].Name = string(col.Name)
		if desc.Columns[i].Type, err = typeText(col.Type); err != nil {
			return "", err
		}
	}
	b, err := json.Marshal(desc)
	if err != nil {
		return "", err
	}
	return string(b), nil
}

func decodeTableUdfReturnDescriptor(ctx context.Context, descriptor string) (tableUdfReturnDescriptor, error) {
	var desc tableUdfReturnDescriptor
	if err := json.Unmarshal([]byte(descriptor), &desc); err != nil || len(desc.Columns) == 0 {
		return desc, moerr.NewInternalErrorf(ctx, "invalid table function return descriptor %q", descriptor)
	}
	return desc, nil
}

// TableUdfReturnDescriptorUsesJSONOrDecimal reports whether a RETURNS TABLE
// function declares any JSON or DECIMAL argument or output column.
func TableUdfReturnDescriptorUsesJSONOrDecimal(descriptor string) bool {
	if descriptor == "" {
		return false
	}
	var desc tableUdfReturnDescriptor
	if err := json.Unmarshal([]byte(descriptor), &desc); err != nil {
		return true
	}
	isJSONOrDecimal := func(t string) bool {
		t = strings.ToLower(strings.TrimSpace(t))
		return strings.HasPrefix(t, "json") || strings.HasPrefix(t, "decimal") || strings.HasPrefix(t, "numeric")
	}
	for _, arg := range desc.Args {
		if isJSONOrDecimal(arg) {
			return true
		}
	}
	for _, col := range desc.Columns {
		if isJSONOrDecimal(col.Type) {
			return true
		}
	}
	return false
}

// tableUdfColumnType parses a declared column type back into a plan type.
func tableUdfColumnType(ctx context.Context, text string) (plan.Type, error) {
	stmt, err := parsers.ParseOne(ctx, dialect.MYSQL, "select cast(null as "+text+")", 1)
	if err != nil {
		return plan.Type{}, err
	}
	defer stmt.Free()
	if sel, ok := stmt.(*tree.Select); ok {
		if clause, ok := sel.Select.(*tree.SelectClause); ok && len(clause.Exprs) == 1 {
			if cast, ok := clause.Exprs[0].Expr.(*tree.CastExpr); ok {
				return getTypeFromAst(ctx, cast.Type)
			}
		}
	}
	return plan.Type{}, moerr.NewInternalErrorf(ctx, "invalid table function column type %q", text)
}

// ValidateSQLTableUdfBody checks, at CREATE, that the body of a RETURNS TABLE
// function is exactly one query. The body is not bound: the tables it reads
// may not exist yet.
func ValidateSQLTableUdfBody(ctx context.Context, body, sqlMode string) error {
	stmts, _, queryBody, err := function.ParseSQLUdfBody(ctx, body, 1, sqlMode)
	defer func() {
		for _, stmt := range stmts {
			stmt.Free()
		}
	}()
	if err != nil {
		return err
	}
	if !queryBody || len(stmts) != 1 {
		return moerr.NewInvalidInput(ctx, "the body of a RETURNS TABLE function must be one query")
	}
	if _, ok := stmts[0].(*tree.Select); !ok {
		return moerr.NewInvalidInput(ctx, "the body of a RETURNS TABLE function must be one query")
	}
	return nil
}

// buildTableUdf plans a call of a user-defined table function in FROM. The
// function is found by name and argument types; a name that is not a function
// keeps the builtin "not supported" error. A SQL table function is inlined as
// a derived table, as a view is.
func (builder *QueryBuilder) buildTableUdf(tbl *tree.TableFunction, ctx *BindContext, args []*plan.Expr) (int32, error) {
	name := tbl.Id()
	notSupported := moerr.NewNotSupportedf(builder.GetContext(), "table function '%s' not supported", name)
	binder, ok := ctx.binder.(*TableBinder)
	if !ok {
		return 0, notSupported
	}
	// A prepared-statement parameter or a variable has no type until it is
	// executed; it matches any declared type and is cast to it below.
	resolveArgs, copied := args, false
	for i, arg := range args {
		if arg.GetP() == nil && arg.GetV() == nil {
			continue
		}
		if !copied {
			resolveArgs, copied = append([]*plan.Expr(nil), args...), true
		}
		untyped := *arg
		untyped.Typ = plan.Type{Id: int32(types.T_any)}
		resolveArgs[i] = &untyped
	}
	// A call names its database, or, inside a view or another table
	// function, resolves in that object's database rather than the session's.
	database := tbl.Database()
	if database == "" {
		database = ctx.defaultDatabase
	}
	var udf *function.Udf
	var err error
	if resolver, ok := viewUdfResolverOf(builder.compCtx); ok && database != "" {
		udf, err = resolver.ResolveViewUdf(name, resolveArgs, database)
	} else if tbl.Database() != "" {
		return 0, moerr.NewNotSupportedf(builder.GetContext(), "table function %s.%s in this context", tbl.Database(), name)
	} else {
		udf, err = binder.resolveIndexViewUdf(name, resolveArgs)
	}
	if err != nil {
		if moerr.IsMoErrCode(err, moerr.ErrNotSupported) {
			return 0, notSupported
		}
		return 0, err
	}
	if udf == nil {
		return 0, notSupported
	}
	if !IsTableUdfRetType(udf.RetType) {
		return 0, moerr.NewInvalidInputf(builder.GetContext(), "%s is not a table function", name)
	}
	if IsCallbackTableUdf(udf.Language) {
		return builder.buildCallbackTableUdf(name, udf, ctx, binder, args)
	}
	if udf.Language != string(tree.SQL) {
		return 0, moerr.NewNotSupportedf(builder.GetContext(), "table function %s in language %s", name, udf.Language)
	}
	return builder.buildSQLTableUdf(name, udf, ctx, args)
}

// viewUdfResolverOf finds the resolver that looks a function up in a given
// database, through the planner's wrapping contexts.
func viewUdfResolverOf(compCtx CompilerContext) (ViewUdfResolver, bool) {
	for compCtx != nil {
		if resolver, ok := compCtx.(ViewUdfResolver); ok {
			return resolver, true
		}
		wrapper, ok := compCtx.(interface{ unwrapCompilerContext() CompilerContext })
		if !ok {
			return nil, false
		}
		compCtx = wrapper.unwrapCompilerContext()
	}
	return nil, false
}

func (builder *QueryBuilder) buildSQLTableUdf(name string, udf *function.Udf, ctx *BindContext, args []*plan.Expr) (int32, error) {
	reqCtx := builder.GetContext()
	desc, err := decodeTableUdfReturnDescriptor(reqCtx, udf.ReturnDescriptor)
	if err != nil {
		return 0, err
	}
	cols := desc.Columns
	colTypes := make([]plan.Type, len(cols))
	for i, col := range cols {
		if colTypes[i], err = tableUdfColumnType(reqCtx, col.Type); err != nil {
			return 0, err
		}
	}

	// The body is inlined, so an argument becomes part of it. The body is
	// bound in its own scope and cannot see the caller's tables: an argument
	// that reads one would need a LATERAL derived table.
	for _, arg := range args {
		if tableUdfArgReadsRelation(arg) {
			return 0, moerr.NewNotSupportedf(reqCtx,
				"arguments of SQL table function %s must not refer to columns or subqueries", name)
		}
	}
	if len(desc.Args) != len(args) {
		return 0, moerr.NewInternalErrorf(reqCtx, "table function %s declares %d arguments, called with %d", name, len(desc.Args), len(args))
	}
	castArgs := make([]*plan.Expr, len(args))
	for i, arg := range args {
		target, err := tableUdfColumnType(reqCtx, desc.Args[i])
		if err != nil {
			return 0, err
		}
		if castArgs[i], err = appendCastBeforeExpr(reqCtx, arg, target); err != nil {
			return 0, err
		}
	}

	key := strings.ToLower(udf.Db + "." + name)
	for _, active := range builder.tableUdfPath {
		if active == key {
			return 0, moerr.NewInvalidInputf(reqCtx, "table function %s refers to itself", name)
		}
	}
	builder.tableUdfPath = append(builder.tableUdfPath, key)
	defer func() { builder.tableUdfPath = builder.tableUdfPath[:len(builder.tableUdfPath)-1] }()

	if udf.Revision != 0 {
		routineCall, err := udf.GetRoutineCall()
		if err != nil {
			return 0, moerr.NewInvalidInputf(reqCtx, "SQL routine is not executable: %v", err)
		}
		if err = builder.assignRoutineCallsite(routineCall); err != nil {
			return 0, moerr.NewInvalidInputf(reqCtx, "%v", err)
		}
		if err = builder.recordRoutinePlanDependency(routineCall); err != nil {
			return 0, moerr.NewInvalidInputf(reqCtx, "%v", err)
		}
	}

	// Arguments are reached by position ($n, through a marker identifier the
	// body cannot contain) and by name. A name takes precedence over a column,
	// as a routine variable does in MySQL.
	sqlMode := "PIPES_AS_CONCAT"
	if udf.SQLMode != nil {
		sqlMode = *udf.SQLMode
	}
	builder.nextSQLUdfCallID++
	callID := builder.nextSQLUdfCallID
	argMap := make(map[string]*plan.Expr, 2*len(castArgs))
	foldedBody := strings.ToLower(udf.Body)
	body := replaceSQLUdfArgMarkers(udf.Body, len(castArgs), sqlMode, func(ordinal int) string {
		marker := fmt.Sprintf("__mo_sql_tvf_%d_arg_%d", callID, ordinal)
		for collision := 1; strings.Contains(foldedBody, marker); collision++ {
			marker = fmt.Sprintf("__mo_sql_tvf_%d_arg_%d_%d", callID, ordinal, collision)
		}
		argMap[marker] = castArgs[ordinal-1]
		return "`" + marker + "`"
	})
	for i, arg := range udf.Args {
		if arg != nil && arg.Name != "" {
			argMap[strings.ToLower(arg.Name)] = castArgs[i]
		}
	}

	stmts, _, queryBody, err := function.ParseSQLUdfBody(reqCtx, body, 1, sqlMode)
	defer func() {
		for _, stmt := range stmts {
			stmt.Free()
		}
	}()
	if err != nil {
		return 0, err
	}
	sel, ok := tableUdfQuery(stmts, queryBody)
	if !ok {
		return 0, moerr.NewInvalidInputf(reqCtx, "the body of table function %s must be one query", name)
	}

	bodyCtx := NewBindContext(builder, nil)
	bodyCtx.ctasExecutionProtocolRequirement = ctx.ctasExecutionProtocolRequirement
	bodyCtx.remapOption = ctx.remapOption
	bodyCtx.snapshot = ctx.snapshot
	bodyCtx.viewPath = ctx.viewPath
	bodyCtx.defaultDatabase = udf.Db
	bodyCtx.cteDatabase = udf.Db
	bodyCtx.cteName = name
	bodyCtx.sqlUdfArgs = argMap

	savedIsForUpdate := builder.isForUpdate
	builder.isForUpdate = false
	defer func() { builder.isForUpdate = savedIsForUpdate }()
	previous := builder.compCtx.GetContext()
	builder.compCtx.SetContext(function.WithPersistedJSONDecimalBinding(
		function.WithPersistedRadixBinding(
			function.WithPersistedPowerBinding(previous, udf.LegacyPower),
			!udf.RadixMagnitude,
		),
		!udf.ExactJSONDecimal,
	))
	defer builder.compCtx.SetContext(previous)

	nodeID, err := builder.bindSelect(sel, bodyCtx, false)
	if err != nil {
		return 0, err
	}
	if len(bodyCtx.headings) != len(cols) {
		return 0, moerr.NewInvalidInputf(reqCtx, "table function %s returns %d columns, but its query produces %d",
			name, len(cols), len(bodyCtx.headings))
	}
	return builder.appendTableUdfOutputBoundary(nodeID, bodyCtx, cols, colTypes)
}

// appendTableUdfOutputBoundary casts the body's columns to the declared types
// and gives them the declared names.
func (builder *QueryBuilder) appendTableUdfOutputBoundary(nodeID int32, ctx *BindContext, cols []TableUdfColumn, colTypes []plan.Type) (int32, error) {
	projects := make([]*plan.Expr, len(ctx.results))
	for i, result := range ctx.results {
		projects[i] = GetColExpr(result.Typ, ctx.rootTag(), int32(i))
	}
	for i := range cols {
		if !sameTableUdfColumnType(projects[i].Typ, colTypes[i]) {
			var err error
			if projects[i], err = appendCastBeforeExpr(builder.GetContext(), projects[i], colTypes[i]); err != nil {
				return 0, err
			}
		}
		ctx.setHeading(i, cols[i].Name, headingProvenance{})
		ctx.setOutputColumnProvenance(int32(i), OutputColumnProvenance{})
	}
	ctx.projectTag = builder.genNewBindTag()
	ctx.resultTag = 0
	ctx.projects, ctx.results = projects, projects
	outputID := builder.appendNode(&plan.Node{
		NodeType:    plan.Node_PROJECT,
		ProjectList: projects,
		Children:    []int32{nodeID},
		BindingTags: []int32{ctx.projectTag},
	}, ctx)
	if builder.tableUdfNodes == nil {
		builder.tableUdfNodes = make(map[int32]struct{})
	}
	builder.tableUdfNodes[outputID] = struct{}{}
	return outputID, nil
}

// sameTableUdfColumnType reports whether a body column already has its
// declared type. A cast there would be a no-op that still hides the column
// from index and filter rules once a predicate is pushed into the body.
func sameTableUdfColumnType(have, want plan.Type) bool {
	return have.Id == want.Id && have.Width == want.Width && have.Scale == want.Scale &&
		have.Charset == want.Charset && have.Enumvalues == want.Enumvalues
}

func tableUdfQuery(stmts []tree.Statement, queryBody bool) (*tree.Select, bool) {
	if !queryBody || len(stmts) != 1 {
		return nil, false
	}
	sel, ok := stmts[0].(*tree.Select)
	return sel, ok
}

// tableUdfArgReadsRelation reports whether an argument reads a column, of
// this query or an outer one, or runs a subquery.
func tableUdfArgReadsRelation(expr *plan.Expr) bool {
	if expr == nil {
		return false
	}
	switch e := expr.Expr.(type) {
	case *plan.Expr_Col, *plan.Expr_Corr, *plan.Expr_Sub:
		return true
	case *plan.Expr_F:
		for _, arg := range e.F.Args {
			if tableUdfArgReadsRelation(arg) {
				return true
			}
		}
	case *plan.Expr_List:
		for _, item := range e.List.List {
			if tableUdfArgReadsRelation(item) {
				return true
			}
		}
	}
	return false
}
